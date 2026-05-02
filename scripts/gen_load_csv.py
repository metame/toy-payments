#!/usr/bin/env python3
"""Generate a CSV of N transactions across at least M unique clients for load testing.

Usage: gen_load_csv.py [num_txs] [num_clients] [out_path]
Defaults: 1_000_000 txs, 10_000 clients, test_files/load_1m.csv
"""
import os
import random
import sys

NUM_TXS = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
NUM_CLIENTS = int(sys.argv[2]) if len(sys.argv) > 2 else 10_000
OUT = sys.argv[3] if len(sys.argv) > 3 else "test_files/load_1m.csv"

random.seed(42)

# Mix tuned so that disputes/resolves/chargebacks have plenty of deposits to
# reference, withdrawals don't drain accounts too fast, and account lockouts
# from chargebacks stay rare enough to keep most clients active.
WEIGHTS = [
    ("deposit", 65),
    ("withdrawal", 25),
    ("dispute", 7),
    ("resolve", 2),
    ("chargeback", 1),
]
choices = [t for t, w in WEIGHTS for _ in range(w)]

# Track recent deposit tx ids per client so dispute/resolve/chargeback can
# reference a real prior tx for that client. Bounded size keeps memory flat.
RECENT_PER_CLIENT = 8
recent_deposits = {}  # client -> list[tx_id]

# First, ensure every client gets at least one deposit so the unique-client
# count is guaranteed >= NUM_CLIENTS regardless of random sampling.
seeded_clients = set()

tx_counter = 1

os.makedirs(os.path.dirname(OUT), exist_ok=True)
with open(OUT, "w") as f:
    f.write("type, client, tx, amount\n")

    # Seed every client with a single small deposit up front.
    for c in range(1, NUM_CLIENTS + 1):
        amt = round(random.uniform(10.0, 1000.0), 4)
        f.write(f"deposit, {c}, {tx_counter}, {amt}\n")
        recent_deposits[c] = [tx_counter]
        seeded_clients.add(c)
        tx_counter += 1

    remaining = NUM_TXS - NUM_CLIENTS
    for _ in range(remaining):
        t = random.choice(choices)
        client = random.randint(1, NUM_CLIENTS)

        if t == "deposit":
            tx_id = tx_counter
            tx_counter += 1
            amt = round(random.uniform(0.01, 1000.0), 4)
            f.write(f"deposit, {client}, {tx_id}, {amt}\n")
            buf = recent_deposits.setdefault(client, [])
            buf.append(tx_id)
            if len(buf) > RECENT_PER_CLIENT:
                buf.pop(0)
        elif t == "withdrawal":
            tx_id = tx_counter
            tx_counter += 1
            # Keep withdrawals modest so most succeed; engine treats
            # insufficient-funds as a no-op so a few failures are fine.
            amt = round(random.uniform(0.01, 50.0), 4)
            f.write(f"withdrawal, {client}, {tx_id}, {amt}\n")
        else:
            # dispute/resolve/chargeback: reference one of the client's
            # recent deposits. The engine validates the state machine, so
            # invalid sequences (e.g. resolving a non-disputed tx) become
            # no-ops without breaking parsing.
            buf = recent_deposits.get(client)
            if not buf:
                # No deposits yet for this client; fall back to a deposit.
                tx_id = tx_counter
                tx_counter += 1
                amt = round(random.uniform(0.01, 1000.0), 4)
                f.write(f"deposit, {client}, {tx_id}, {amt}\n")
                recent_deposits.setdefault(client, []).append(tx_id)
                continue
            ref_tx = random.choice(buf)
            f.write(f"{t}, {client}, {ref_tx},\n")

print(f"wrote {NUM_TXS} rows referencing {NUM_CLIENTS} clients to {OUT}", file=sys.stderr)
