"""Modernization of Enterprise Financial Data Platforms (base project).

Moves legacy files into a layered database:
  RAW (as received) -> CLEAN (validated) -> REPORTING (views)
and reconciles totals so that no record is silently lost.

Run:  python platform_pipeline.py
Needs Python 3.8 or newer. No external libraries.
"""

import csv
import sqlite3
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

SCHEMA = """
DROP VIEW IF EXISTS account_balances;
DROP VIEW IF EXISTS monthly_summary;
DROP TABLE IF EXISTS raw_records;
DROP TABLE IF EXISTS rejected;
DROP TABLE IF EXISTS transactions;
DROP TABLE IF EXISTS accounts;

CREATE TABLE raw_records (
    raw_id INTEGER PRIMARY KEY, source TEXT, line_no INTEGER, content TEXT);
CREATE TABLE rejected (
    raw_id INTEGER PRIMARY KEY REFERENCES raw_records(raw_id), reason TEXT);
CREATE TABLE accounts (
    account_id TEXT PRIMARY KEY, customer TEXT NOT NULL, branch TEXT NOT NULL);
-- Money is stored as whole paise/cents to avoid rounding errors.
CREATE TABLE transactions (
    txn_id     TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    txn_date   TEXT NOT NULL,
    type       TEXT NOT NULL CHECK (type IN ('CREDIT', 'DEBIT')),
    amount     INTEGER NOT NULL CHECK (amount > 0),
    source     TEXT NOT NULL,
    raw_id     INTEGER NOT NULL REFERENCES raw_records(raw_id));

CREATE VIEW account_balances AS
SELECT a.account_id, a.customer, a.branch,
       COUNT(t.txn_id) AS transactions,
       COALESCE(SUM(CASE t.type WHEN 'CREDIT' THEN t.amount
                                ELSE -t.amount END), 0) / 100.0 AS net_movement
FROM accounts a LEFT JOIN transactions t USING (account_id)
GROUP BY a.account_id;

CREATE VIEW monthly_summary AS
SELECT substr(txn_date, 1, 7) AS month,
       SUM(CASE type WHEN 'CREDIT' THEN amount ELSE 0 END) / 100.0 AS credits,
       SUM(CASE type WHEN 'DEBIT'  THEN amount ELSE 0 END) / 100.0 AS debits
FROM transactions GROUP BY month;
"""


def to_minor_units(text):
    try:
        value = Decimal(text.strip().replace(",", ""))
    except InvalidOperation:
        raise ValueError(f"bad amount {text!r}")
    if not value.is_finite() or value <= 0 or value != value.quantize(Decimal("0.01")):
        raise ValueError(f"bad amount {text!r}")
    return int(value * 100)


# --------------------------------------------------- One parser per legacy feed

def parse_mainframe(line):
    """Fixed width: id(8) account(6) date(8, YYYYMMDD) C/D(1) amount in paise(12)."""
    if len(line) != 35:
        raise ValueError(f"record length {len(line)}, expected 35")
    amount = line[23:35]
    if not (amount.isascii() and amount.isdigit()) or int(amount) == 0:
        raise ValueError(f"bad amount {amount!r}")
    types = {"C": "CREDIT", "D": "DEBIT"}
    if line[22] not in types:
        raise ValueError(f"bad type {line[22]!r}")
    return {"txn_id": line[0:8].strip(), "account_id": line[8:14].strip(),
            "txn_date": datetime.strptime(line[14:22], "%Y%m%d").date().isoformat(),
            "type": types[line[22]], "amount": int(amount)}


def parse_branch(line):
    """Semicolon file: ref;acct;dd/mm/yyyy;signed amount (negative = debit)."""
    parts = [p.strip() for p in line.split(";")]
    if len(parts) != 4:
        raise ValueError("expected 4 fields")
    ref, account, date, amount = parts
    debit = amount.startswith("-")
    return {"txn_id": ref.upper(), "account_id": account.upper(),
            "txn_date": datetime.strptime(date, "%d/%m/%Y").date().isoformat(),
            "type": "DEBIT" if debit else "CREDIT",
            "amount": to_minor_units(amount[1:] if debit else amount)}


FEEDS = [("legacy_mainframe.dat", parse_mainframe, False),
         ("legacy_branch.txt", parse_branch, True)]   # True = has a header row


# ------------------------------------------------------------------- Pipeline

def load_accounts(db, path):
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            db.execute("INSERT INTO accounts VALUES (?, ?, ?)",
                       (r["account_id"].strip().upper(),
                        r["customer"].strip().title(), r["branch"].strip().title()))


def ingest(db, path, parser, has_header):
    """Keep every line in RAW, then load the valid ones into CLEAN."""
    source = path.name
    with open(path, encoding="utf-8-sig") as f:
        for number, line in enumerate(f, start=1):
            line = line.rstrip("\r\n")
            if not line.strip() or (has_header and number == 1):
                continue
            raw_id = db.execute(
                "INSERT INTO raw_records (source, line_no, content) VALUES (?, ?, ?)",
                (source, number, line)).lastrowid
            try:
                t = parser(line)
                if not t["txn_id"]:
                    raise ValueError("missing transaction id")
                if not db.execute("SELECT 1 FROM accounts WHERE account_id = ?",
                                  (t["account_id"],)).fetchone():
                    raise ValueError(f"unknown account {t['account_id']}")
                if db.execute("SELECT 1 FROM transactions WHERE txn_id = ?",
                              (t["txn_id"],)).fetchone():
                    raise ValueError(f"duplicate transaction {t['txn_id']}")
                db.execute(
                    "INSERT INTO transactions VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (t["txn_id"], t["account_id"], t["txn_date"], t["type"],
                     t["amount"], source, raw_id))
            except ValueError as error:
                db.execute("INSERT INTO rejected VALUES (?, ?)", (raw_id, str(error)))


def reconcile(db):
    """Received records must equal loaded plus rejected, for each source."""
    rows = db.execute(
        """SELECT r.source,
                  COUNT(*) AS received,
                  COUNT(t.txn_id) AS loaded,
                  COUNT(x.raw_id) AS rejected,
                  COALESCE(SUM(t.amount), 0) / 100.0 AS loaded_value
           FROM raw_records r
           LEFT JOIN transactions t ON t.raw_id = r.raw_id
           LEFT JOIN rejected x ON x.raw_id = r.raw_id
           GROUP BY r.source""").fetchall()
    result = []
    for r in rows:
        row = dict(r)
        row["status"] = ("BALANCED" if r["received"] == r["loaded"] + r["rejected"]
                         else "MISMATCH")
        result.append(row)
    return result


def print_table(title, rows):
    rows = [dict(r) for r in rows]
    print(f"\n=== {title} ===")
    if not rows:
        print("None")
        return
    headers = list(rows[0])

    def text(v):
        return f"{v:,.2f}" if isinstance(v, float) else str(v)

    widths = [max(len(h), *(len(text(r[h])) for r in rows)) for h in headers]
    print("  ".join(h.ljust(w) for h, w in zip(headers, widths)))
    for row in rows:
        print("  ".join(text(row[h]).ljust(w) for h, w in zip(headers, widths)))


def export(db, view, path):
    cursor = db.execute(f"SELECT * FROM {view}")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([c[0] for c in cursor.description])
        writer.writerows(cursor)


def run(folder=BASE_DIR):
    """Full reload each time, so running twice gives the same result."""
    folder = Path(folder)
    for name in ["accounts.csv"] + [f[0] for f in FEEDS]:
        if not (folder / name).is_file():
            raise FileNotFoundError(f"missing source file {name}")

    db = sqlite3.connect(folder / "platform.db")
    db.row_factory = sqlite3.Row
    try:
        db.executescript(SCHEMA)
        with db:
            load_accounts(db, folder / "accounts.csv")
            for name, parser, has_header in FEEDS:
                ingest(db, folder / name, parser, has_header)

        print_table("Reconciliation", reconcile(db))
        print_table("Rejected records", db.execute(
            """SELECT r.source, r.line_no, x.reason
               FROM rejected x JOIN raw_records r USING (raw_id)
               ORDER BY r.raw_id"""))
        print_table("Account balances (net movement)",
                    db.execute("SELECT * FROM account_balances"))
        print_table("Monthly summary",
                    db.execute("SELECT * FROM monthly_summary"))
        for view in ("account_balances", "monthly_summary"):
            export(db, view, folder / f"{view}.csv")
        print("\nReports saved as CSV. Database: platform.db")
    finally:
        db.close()


if __name__ == "__main__":
    try:
        run()
    except (OSError, ValueError, KeyError, AttributeError, sqlite3.Error) as error:
        print(f"Error: {error}")
