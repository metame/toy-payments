use std::collections::HashMap;
use std::env;
use std::fmt::{Debug, Display};
use std::path::Path;

use csv::Trim;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::types::Text;
use sqlx::{Connection, SqliteConnection};
use thiserror::Error;

// Since we're processing transactions serially and the transaction store (sqlite)
// only allows a single writer, there's no benefit to multi-threaded.
#[tokio::main(flavor = "current_thread")]
async fn main() -> TpResult<()> {
    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        eprintln!("Wrong number of args passed");
        println!("Usage: toy-payments <FILE>");
        std::process::exit(2); // standard cli usage error exit code
    }

    let path = Path::new(&args[1]);

    let mut tx_store = TransactionStore::init().await?;

    tx_store.load_csv(path).await?;

    tx_store.write_accounts(std::io::stdout())?;

    Ok(())
}

#[derive(Error, Debug)]
enum TpError {
    #[error("File does not exist or cannot be opened at path: {path}, error: {e}")]
    FileOpen { path: String, e: String },
    #[error("Transaction {tx} is invalid: {msg}")]
    InvalidTransaction { tx: u32, msg: &'static str },
    #[error("Error while parsing: {0}")]
    Parse(csv::Error),
    #[error("Error writing accounts csv: {0}")]
    WriteCsv(csv::Error),
    #[error("Error flushing accounts csv: {0}")]
    WriteIo(std::io::Error),
    #[error("Error initializing sqlite: {0}")]
    SqliteInit(sqlx::Error),
    #[error("Error applying schema to sqlite: {0}")]
    SqliteMigrate(sqlx::migrate::MigrateError),
    #[error("Error querying sqlite: {0}")]
    SqliteError(#[from] sqlx::Error),
}

type TpResult<T> = Result<T, TpError>;

/// Store for processed transactions.
///
/// Only transactions that need to be referenced later will be stored
struct TransactionStore {
    accounts: HashMap<u16, Account>,
    conn: SqliteConnection,
}

impl TransactionStore {
    /// Initializes store with underlying ephemeral file-based instace of sqlite
    /// with schema fully applied.
    pub async fn init() -> TpResult<Self> {
        let mut conn = SqliteConnection::connect("sqlite:?mode=rwc&cache=private")
            .await
            .map_err(TpError::SqliteInit)?;

        sqlx::migrate!()
            .run(&mut conn)
            .await
            .map_err(TpError::SqliteMigrate)?;

        Ok(Self {
            accounts: HashMap::new(),
            conn,
        })
    }

    pub async fn load_csv(&mut self, path: &Path) -> TpResult<()> {
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .trim(Trim::All)
            .from_path(path)
            .map_err(|e| TpError::FileOpen {
                path: path.to_string_lossy().to_string(),
                e: e.to_string(),
            })?;

        self.load_transactions(&mut rdr).await?;

        Ok(())
    }

    async fn load_transactions<R>(&mut self, rdr: &mut csv::Reader<R>) -> TpResult<()>
    where
        R: std::io::Read,
    {
        for tx_result in rdr.deserialize() {
            let tx: RawTransaction = tx_result.map_err(TpError::Parse)?;

            self.handle_transaction(tx).await?;
        }

        Ok(())
    }

    async fn handle_transaction(&mut self, raw_tx: RawTransaction) -> TpResult<()> {
        let RawTransaction {
            tx_type,
            client,
            tx,
            amount,
        } = raw_tx;

        // Cap precision at 4 dp at input just in case the data providers lied
        // all output (account balances, persisted tx's) will remain max 4dp
        let amount = amount.map(|a| a.round_dp(4));

        let mut account = self
            .accounts
            .get(&client)
            .cloned()
            .unwrap_or_else(|| Account::new(client));

        if account.locked {
            // do nothing
            return Ok(());
        }

        match tx_type {
            TransactionStatus::Deposit => {
                let amount = amount.ok_or_else(|| TpError::InvalidTransaction {
                    tx,
                    msg: "deposit transaction amount is missing or invalid",
                })?;

                if amount <= Decimal::ZERO {
                    // ignore non-positive amounts; treating them as valid would
                    // turn a "deposit" into an unchecked debit
                    return Ok(());
                }

                account.available = account.available + amount;
                account.total = account.total + amount;

                let transaction = Transaction::new(tx, tx_type, client, amount);
                self.insert_tx(&transaction).await?;
            }
            TransactionStatus::Withdrawal => {
                let amount = amount.ok_or_else(|| TpError::InvalidTransaction {
                    tx,
                    msg: "withdrawal transaction amount is missing or invalid",
                })?;

                if amount <= Decimal::ZERO {
                    // ignore non-positive amounts; otherwise the available-funds
                    // check is bypassed and a "withdrawal" would credit the account
                    return Ok(());
                }

                if account.available < amount {
                    // insufficient funds
                    return Ok(());
                }

                account.available = account.available - amount;
                account.total = account.total - amount;
            }
            TransactionStatus::Dispute => {
                if let Some(stored) = self.get_tx(tx).await?
                    && stored.status == TransactionStatus::Deposit
                    && stored.client == client
                {
                    account.available = account.available - stored.amount.0;
                    account.held = account.held + stored.amount.0;
                    self.update_tx_status(tx, tx_type).await?;
                } else {
                    // only a deposit owned by the disputing client can be disputed
                    return Ok(());
                }
            }
            TransactionStatus::Resolve => {
                if let Some(stored) = self.get_tx(tx).await?
                    && stored.status == TransactionStatus::Dispute
                    && stored.client == client
                {
                    account.available = account.available + stored.amount.0;
                    account.held = account.held - stored.amount.0;
                    self.update_tx_status(tx, tx_type).await?;
                } else {
                    // only a disputed tx owned by the resolving client can be resolved
                    return Ok(());
                }
            }
            TransactionStatus::Chargeback => {
                if let Some(stored) = self.get_tx(tx).await?
                    && stored.status == TransactionStatus::Dispute
                    && stored.client == client
                {
                    account.locked = true;
                    account.held = account.held - stored.amount.0;
                    account.total = account.total - stored.amount.0;
                    self.update_tx_status(tx, tx_type).await?;
                } else {
                    // only a disputed tx owned by the charging-back client can be charged back
                    return Ok(());
                }
            }
        }

        self.accounts.insert(client, account);

        Ok(())
    }

    pub async fn insert_tx(&mut self, tx: &Transaction) -> TpResult<()> {
        let amount = tx.amount.0.to_string();
        sqlx::query!(
            "INSERT INTO transactions (id, status, client, amount) VALUES (?, ?, ?, ?)",
            tx.id,
            tx.status,
            tx.client,
            amount,
        )
        .execute(&mut self.conn)
        .await?;

        Ok(())
    }

    pub async fn get_tx(&mut self, tx_id: u32) -> TpResult<Option<Transaction>> {
        Ok(sqlx::query_as!(
            Transaction,
            r#"SELECT id as "id: u32", status as "status: _", client as "client: u16", amount as "amount: _" FROM transactions WHERE id = ?"#,
            tx_id,
        )
        .fetch_optional(&mut self.conn)
        .await?)
    }

    pub async fn update_tx_status(
        &mut self,
        tx_id: u32,
        status: TransactionStatus,
    ) -> TpResult<()> {
        sqlx::query!("UPDATE transactions SET status=? where id=?", status, tx_id,)
            .execute(&mut self.conn)
            .await?;

        Ok(())
    }

    pub fn write_accounts<W: std::io::Write>(&self, w: W) -> TpResult<()> {
        let mut wtr = csv::Writer::from_writer(w);
        for account in self.accounts.values() {
            wtr.serialize(account).map_err(TpError::WriteCsv)?;
        }
        wtr.flush().map_err(TpError::WriteIo)?;
        Ok(())
    }
}

/// A transaction as represented by lines of input csv data
#[derive(Debug, Deserialize)]
struct RawTransaction {
    #[serde(rename = "type")]
    tx_type: TransactionStatus,
    client: u16,
    tx: u32,
    amount: Option<Decimal>,
}

/// A transaction as it is persisted for retrieval and update
#[derive(Debug)]
struct Transaction {
    id: u32,
    status: TransactionStatus,
    client: u16,
    amount: Text<Decimal>,
}

impl Transaction {
    pub fn new(id: u32, status: TransactionStatus, client: u16, amount: Decimal) -> Self {
        Transaction {
            id,
            status,
            client,
            amount: Text(amount),
        }
    }
}

/// Used for both the raw transaction's type coming from csv inputs
/// and status for transaction persistence
#[derive(Debug, Deserialize, PartialEq, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(rename_all = "lowercase")]
enum TransactionStatus {
    Deposit,
    Withdrawal,
    Dispute,
    Resolve,
    Chargeback,
}

impl Display for TransactionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Deposit => write!(f, "deposit"),
            Self::Withdrawal => write!(f, "withdrawal"),
            Self::Dispute => write!(f, "dispute"),
            Self::Resolve => write!(f, "resolve"),
            Self::Chargeback => write!(f, "chargeback"),
        }
    }
}

#[derive(Clone, Debug, Serialize, Default)]
struct Account {
    client: u16,
    available: Decimal,
    held: Decimal,
    total: Decimal,
    locked: bool,
}

impl Account {
    pub fn new(client: u16) -> Self {
        Self {
            client,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod test {
    use std::str::FromStr;

    use super::*;

    async fn run(csv: &str) -> TransactionStore {
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .trim(Trim::All)
            .from_reader(csv.as_bytes());
        let mut tx_store = TransactionStore::init().await.unwrap();
        tx_store.load_transactions(&mut rdr).await.unwrap();
        tx_store
    }

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn assert_account(
        store: &TransactionStore,
        client: u16,
        available: &str,
        held: &str,
        total: &str,
        locked: bool,
    ) {
        let acct = store
            .accounts
            .get(&client)
            .unwrap_or_else(|| panic!("missing account {client}"));
        assert_eq!(acct.available, dec(available), "client {client} available");
        assert_eq!(acct.held, dec(held), "client {client} held");
        assert_eq!(acct.total, dec(total), "client {client} total");
        assert_eq!(acct.locked, locked, "client {client} locked");
    }

    // LLM-generated
    #[tokio::test]
    async fn test_simple_deposits_and_withdrawals_two_accounts() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
deposit, 2, 2, 10.0
deposit, 1, 3, 2.5
withdrawal, 1, 4, 3.0
withdrawal, 2, 5, 4.0
"#;
        let store = run(csv).await;
        // client 1: 5.0 + 2.5 - 3.0 = 4.5
        assert_account(&store, 1, "4.5", "0", "4.5", false);
        // client 2: 10.0 - 4.0 = 6.0
        assert_account(&store, 2, "6.0", "0", "6.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_account_with_dispute() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
deposit, 1, 2, 3.0
dispute, 1, 1
"#;
        let store = run(csv).await;
        // disputed deposit of 5.0: available = 8 - 5 = 3, held = 5, total = 8
        assert_account(&store, 1, "3.0", "5.0", "8.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_dispute_then_withdraw_more_than_available_fails() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
deposit, 1, 2, 3.0
dispute, 1, 1
withdrawal, 1, 3, 5.0
"#;
        let store = run(csv).await;
        // available is 3.0 after dispute, so 5.0 withdrawal is a no-op
        assert_account(&store, 1, "3.0", "5.0", "8.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_dispute_then_withdraw_less_than_available_succeeds() {
        let csv = r#"
type, client, tx, amount
deposit, 2, 1, 5.0
deposit, 2, 2, 3.0
dispute, 2, 1
withdrawal, 2, 3, 2.0
"#;
        let store = run(csv).await;
        // available 3.0 - 2.0 = 1.0, held = 5.0, total = 8.0 - 2.0 = 6.0
        assert_account(&store, 2, "1.0", "5.0", "6.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_account_with_resolve() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
deposit, 1, 2, 3.0
dispute, 1, 1
resolve, 1, 1
"#;
        let store = run(csv).await;
        // dispute moves 5.0 to held, resolve moves it back: available = 8.0, held = 0, total = 8.0
        assert_account(&store, 1, "8.0", "0", "8.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_resolve_then_withdraw_succeeds() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
deposit, 1, 2, 3.0
dispute, 1, 1
resolve, 1, 1
withdrawal, 1, 3, 4.0
"#;
        let store = run(csv).await;
        // post-resolve available = 8.0, withdraw 4.0 -> available = 4.0, total = 4.0
        assert_account(&store, 1, "4.0", "0", "4.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_withdrawal_more_than_available_fails() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
withdrawal, 1, 2, 10.0
"#;
        let store = run(csv).await;
        // withdrawal exceeds available -> no-op
        assert_account(&store, 1, "5.0", "0", "5.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_four_decimal_place_precision_is_preserved() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 1.0001
deposit, 1, 2, 2.0002
deposit, 1, 3, 0.0001
withdrawal, 1, 4, 0.0003
"#;
        let store = run(csv).await;
        // 1.0001 + 2.0002 + 0.0001 - 0.0003 = 3.0001
        assert_account(&store, 1, "3.0001", "0", "3.0001", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_smallest_representable_amount() {
        // 0.0001 is the smallest amount we support; verify it round-trips
        // through deposit, dispute, and resolve without loss.
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 0.0001
dispute, 1, 1
"#;
        let store = run(csv).await;
        assert_account(&store, 1, "0", "0.0001", "0.0001", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_large_amounts_within_28_significant_digits() {
        // rust_decimal supports up to 28 significant digits. With 4 decimal
        // places that leaves 24 digits for the integer part. Verify a value
        // at that boundary survives deposit + withdrawal + dispute round-trip.
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 999999999999999999999999.9999
deposit, 1, 2, 0.0001
withdrawal, 1, 3, 0.0001
dispute, 1, 1
"#;
        let store = run(csv).await;
        // After tx 1+2: total = 1000000000000000000000000.0000
        // After withdrawal of 0.0001: total = 999999999999999999999999.9999
        // After dispute on tx 1: hold 999999999999999999999999.9999,
        // available = 0.0000, total unchanged
        assert_account(
            &store,
            1,
            "0.0000",
            "999999999999999999999999.9999",
            "999999999999999999999999.9999",
            false,
        );
    }

    // LLM-generated
    #[tokio::test]
    async fn test_write_accounts_csv() {
        let csv = r#"
type, client, tx, amount
deposit, 2, 1, 10.0
deposit, 1, 2, 5.0
withdrawal, 1, 3, 2.0
deposit, 3, 4, 1.2345
dispute, 3, 4
chargeback, 3, 4
"#;
        let store = run(csv).await;
        let mut buf = Vec::new();
        store.write_accounts(&mut buf).unwrap();
        let output = String::from_utf8(buf).unwrap();
        let mut lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.remove(0), "client,available,held,total,locked");
        lines.sort();
        assert_eq!(
            lines,
            vec![
                "1,3.0,0,3.0,false",
                "2,10.0,0,10.0,false",
                "3,0.0000,0.0000,0.0000,true",
            ]
        );
    }

    // LLM-generated
    #[tokio::test]
    async fn test_dispute_resolve_chargeback_for_nonexistent_tx_are_noops() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
dispute, 1, 99
resolve, 1, 99
chargeback, 1, 99
"#;
        let store = run(csv).await;
        // each reference to tx 99 (which doesn't exist) is a no-op,
        // so balances reflect only the deposit and the account stays unlocked.
        assert_account(&store, 1, "5.0", "0", "5.0", false);
    }

    #[tokio::test]
    async fn test_dispute_with_mismatched_client_is_ignored() {
        // tx 100 belongs to client 1; a dispute filed by client 2 must not
        // move client 1's funds onto client 2's account.
        let csv = r#"
type, client, tx, amount
deposit, 1, 100, 10.0
deposit, 2, 200, 5.0
dispute, 2, 100
"#;
        let store = run(csv).await;
        assert_account(&store, 1, "10.0", "0", "10.0", false);
        assert_account(&store, 2, "5.0", "0", "5.0", false);
    }

    #[tokio::test]
    async fn test_resolve_and_chargeback_with_mismatched_client_are_ignored() {
        // dispute is legitimate (client 1, tx 1), but the resolve/chargeback
        // come in from client 2 — both must be ignored.
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 10.0
dispute, 1, 1
resolve, 2, 1
chargeback, 2, 1
"#;
        let store = run(csv).await;
        // dispute is the only thing that took effect on client 1
        assert_account(&store, 1, "0.0", "10.0", "10.0", false);
        // client 2 never had an account created
        assert!(store.accounts.get(&2).is_none());
    }

    #[tokio::test]
    async fn test_negative_and_zero_amounts_are_ignored() {
        // non-positive deposits/withdrawals must be no-ops, otherwise a
        // negative withdrawal would bypass the available-funds check.
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 10.0
withdrawal, 1, 2, -5.0
deposit, 1, 3, -3.0
withdrawal, 1, 4, 0
deposit, 1, 5, 0
"#;
        let store = run(csv).await;
        assert_account(&store, 1, "10.0", "0", "10.0", false);
    }

    // LLM-generated
    #[tokio::test]
    async fn test_chargeback_locks_account_and_subsequent_txs_are_noop() {
        let csv = r#"
type, client, tx, amount
deposit, 1, 1, 5.0
deposit, 1, 2, 3.0
dispute, 1, 1
chargeback, 1, 1
deposit, 1, 4, 100.0
withdrawal, 1, 5, 1.0
"#;
        let store = run(csv).await;
        // chargeback removes held 5.0 and total 5.0, locks the account.
        // subsequent deposit + withdrawal must be no-ops.
        // available = 3.0 (from tx 2), held = 0, total = 3.0, locked = true
        assert_account(&store, 1, "3.0", "0", "3.0", true);
    }
}
