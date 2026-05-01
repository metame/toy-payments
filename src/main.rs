use std::env;
use std::fmt::{Debug, Display};
use std::path::Path;
use std::{collections::HashMap, str::FromStr};

use csv::Trim;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

fn main() {
    let args: Vec<String> = env::args().collect();

    if args.len() != 2 {
        eprintln!("Wrong number of args passed");
        println!("Usage: toy-payments <FILE>");
        std::process::exit(2); // standard cli usage error exit code
    }

    let path = Path::new(&args[1]);

    let mut tx_store = TransactionStore::new();

    match tx_store.load_csv(path) {
        Ok(_) => (),
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    }

    println!("Hello, world!");
}

#[derive(Error, Debug)]
enum TpError {
    #[error("File does not exist or cannot be opened at path: {path}, error: {e}")]
    FileOpen { path: String, e: String },
    #[error("Transaction {tx} is invalid: {msg}")]
    InvalidTransaction { tx: u32, msg: &'static str },
    #[error("Error while parsing: {0}")]
    Parse(csv::Error),
}

type TpResult<T> = Result<T, TpError>;

/// Store for processed transactions.
///
/// Only transactions that need to be referenced later will be stored
struct TransactionStore {
    store: HashMap<u32, Transaction>,
    accounts: HashMap<u16, Account>,
}

impl TransactionStore {
    pub fn new() -> Self {
        Self {
            store: HashMap::new(),
            accounts: HashMap::new(),
        }
    }

    pub fn load_csv(&mut self, path: &Path) -> TpResult<()> {
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .trim(Trim::All)
            .from_path(path)
            .map_err(|e| TpError::FileOpen {
                path: path.to_string_lossy().to_string(),
                e: e.to_string(),
            })?;

        self.load_transactions(&mut rdr)?;

        Ok(())
    }

    fn load_transactions<R>(&mut self, rdr: &mut csv::Reader<R>) -> TpResult<()>
    where
        R: std::io::Read,
    {
        for tx_result in rdr.deserialize() {
            let tx: RawTransaction = tx_result.map_err(TpError::Parse)?;

            println!("{tx:?}");

            self.handle_transaction(tx)?;
        }

        Ok(())
    }

    fn handle_transaction(&mut self, raw_tx: RawTransaction) -> TpResult<()> {
        let RawTransaction {
            tx_type,
            client,
            tx,
            amount,
        } = raw_tx;

        let mut account = self
            .accounts
            .get(&client)
            .cloned()
            .unwrap_or_else(|| Account::new(client));

        if account.locked {
            // do nothing
            eprintln!("No further transactions can be made on account {client}");
            return Ok(());
        }

        match tx_type {
            TransactionStatus::Deposit => {
                let amount = amount
                    .as_deref()
                    .and_then(|a| Decimal::from_str(a).ok())
                    .ok_or_else(|| TpError::InvalidTransaction {
                        tx,
                        msg: "deposit transaction amount is missing or invalid",
                    })?;

                account.available = account.available + amount;
                account.total = account.total + amount;

                let transaction = Transaction::new(tx, tx_type, client, amount);
                self.store.insert(tx, transaction);
            }
            TransactionStatus::Withdrawal => {
                let amount = amount
                    .as_deref()
                    .and_then(|a| Decimal::from_str(a).ok())
                    .ok_or_else(|| TpError::InvalidTransaction {
                        tx,
                        msg: "deposit transaction amount is missing or invalid",
                    })?;

                if account.available < amount {
                    // insufficient funds
                    return Ok(());
                }

                account.available = account.available - amount;
                account.total = account.total - amount;

                let transaction = Transaction::new(tx, tx_type, client, amount);
                self.store.insert(tx, transaction);
            }
            TransactionStatus::Dispute => {
                if let Some(stored) = self.store.get_mut(&tx)
                    && stored.status == TransactionStatus::Deposit
                {
                    account.available = account.available - stored.amount;
                    account.held = account.held + stored.amount;
                } else {
                    // only deposits can be disputed
                    return Ok(());
                }
            }
            TransactionStatus::Resolve => {
                if let Some(stored) = self.store.get_mut(&tx)
                    && stored.status == TransactionStatus::Dispute
                {
                    account.available = account.available + stored.amount;
                    account.held = account.held - stored.amount;
                } else {
                    // only a disputed transaction can be resolved
                    return Ok(());
                }
            }
            TransactionStatus::Chargeback => {
                if let Some(stored) = self.store.get_mut(&tx)
                    && stored.status == TransactionStatus::Dispute
                {
                    account.locked = true;
                    account.held = account.held - stored.amount;
                    account.total = account.total - stored.amount;
                } else {
                    // only a disputed transaction can be chargedback
                    return Ok(());
                }
            }
            _ => (),
        }

        self.accounts.insert(client, account);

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
    amount: Option<String>,
}

/// A transaction as it is persisted for retrieval and update
#[derive(Debug)]
struct Transaction {
    id: u32,
    status: TransactionStatus,
    client: u16,
    amount: Decimal,
}

impl Transaction {
    pub fn new(id: u32, status: TransactionStatus, client: u16, amount: Decimal) -> Self {
        Transaction {
            id,
            status,
            client,
            amount,
        }
    }
}

/// Used for both the raw transaction's type coming from csv inputs
/// and status for transaction persistence
#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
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
            Self::Resolve => write!(f, "Resolve"),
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
    use super::*;

    #[test]
    fn test_deserialize() {
        let csv = r#"
type, client, tx, amount
deposit,1,1,1.0
deposit, 2, 2, 2.0
deposit, 1, 3, 2.0
withdrawal, 1, 4, 1.5
withdrawal, 2, 5, 3.0
dispute, 1, 1
"#;
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .trim(Trim::All)
            .from_reader(csv.as_bytes());
        let mut tx_store = TransactionStore::new();
        assert_eq!(tx_store.load_transactions(&mut rdr).unwrap(), ());
    }
}
