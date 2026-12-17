# Modernization of Enterprise Financial Data Platforms

A base project that migrates financial data from old file formats into a single, checked, layered database.

## How to run

1. Install Python 3.8 or newer.
2. Open a terminal in the project folder.
3. Run `python platform_pipeline.py`.

## Layers

| Layer | Content |
|---|---|
| Raw | Every source line exactly as received (`raw_records`) |
| Clean | Validated, standardised data (`accounts`, `transactions`); failures go to `rejected` |
| Reporting | Views `account_balances` and `monthly_summary`, exported to CSV |

## Sources

- `legacy_mainframe.dat`: fixed-width records (id 8, account 6, date YYYYMMDD, C/D 1, amount in paise 12)
- `legacy_branch.txt`: semicolon separated, dd/mm/yyyy dates, negative amount means debit
- `accounts.csv`: account master

## What is modernized

- Different formats become one data model.
- Each record can be traced back to its original line.
- Reconciliation shows that received = loaded + rejected.
- Money is stored as whole paise, avoiding rounding errors.
- Reports come from database views instead of manual spreadsheets.

## Limitations

All data is made up. The database is rebuilt on each run. `net_movement` is credits minus debits for the loaded records, not a full account balance, because there are no opening balances. SQLite stands in for an enterprise data warehouse.

## Possible extensions

PostgreSQL or a cloud warehouse, scheduled incremental loads, a REST API, dashboards, access control and audit logs.
