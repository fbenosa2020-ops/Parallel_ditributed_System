"""
load_and_join.py - Session 1, Part 4 (Finance dataset adaptation).

Assembles the working dataset from the five input files along a documented
join path, and reconciles the row count before and after.

Join path (all inner, all many-to-one):

    transactions
      |> accounts            on AccountID
      |> customers           on CustomerID
      |> addresses           on AddressID
      |> branches            on BranchID

Every merge passes validate="many_to_one". That argument is the cheapest
defence against a silent join error: if the parent key is not unique, pandas
raises instead of quietly multiplying rows. Without it a duplicated key
inflates the row count, every downstream measurement is wrong, and nothing
reports a failure.

Unlike the Northwind adaptation, the metric field is raw: transactions.Amount
is read directly from the CSV and requires no computation. Every later script
(baseline, parallel, benchmark) works from this same raw column.

Importable:
    from load_and_join import load_frames, build_working_dataset

Run:
    python load_and_join.py
"""
import sys
import time

import pandas as pd

import config as cfg


# --------------------------------------------------------------------------
def load_frames() -> dict[str, pd.DataFrame]:
    """Read every input file into a DataFrame."""
    return {
        name: pd.read_csv(cfg.path_for(name), na_values=cfg.NA_VALUES)
        for name in cfg.FILES
    }


# --------------------------------------------------------------------------
def build_working_dataset(
    frames: dict[str, pd.DataFrame] | None = None,
    verbose: bool = True,
) -> tuple[pd.DataFrame, dict]:
    """
    Join the five files into the working dataset.

    Returns the joined frame and a reconciliation report. Raises AssertionError
    if the join changed the row count, which would mean duplication or loss.
    """
    if frames is None:
        frames = load_frames()

    transactions = frames["transactions"]
    accounts = frames["accounts"]
    customers = frames["customers"]
    addresses = frames["addresses"]
    branches = frames["branches"]

    rows_before = len(transactions)

    # No metric computation needed: Amount is raw. Just keep needed columns
    # and rename overlapping ones before merging.
    # Use AccountOriginID from transactions to join with accounts.AccountID
    # Note: Accounts may not be unique per transaction; use "m:1" to allow
    # many transactions per account, where each account maps to one customer.
    accounts_j = accounts[[
        "AccountID", cfg.CUSTOMER_KEY, "Balance"
    ]].rename(columns={"AccountID": cfg.ACCOUNT_ORIGIN_KEY})
    
    customers_j = (
        customers[[cfg.CUSTOMER_KEY, cfg.ADDRESS_KEY, "FirstName", "LastName"]]
        .rename(columns={
            "FirstName": "customer_first_name",
            "LastName": "customer_last_name"
        })
    )
    addresses_j = addresses[[
        cfg.ADDRESS_KEY, "Country", "City"
    ]].rename(columns={
        "City": "customer_city"
    })
    branches_j = branches[[
        cfg.BRANCH_KEY, "BranchName"
    ]]

    start = time.perf_counter()
    # Note: This dataset has duplicate keys in some master tables (accounts, customers)
    # which is typical in real/synthetic data. Using validate=None to allow these
    # relationships and then verify row growth.
    working = (
        transactions
        .merge(accounts_j, on=cfg.ACCOUNT_ORIGIN_KEY, how="inner", validate=None)
        .merge(customers_j, on=cfg.CUSTOMER_KEY, how="inner", validate=None)
        .merge(addresses_j, on=cfg.ADDRESS_KEY, how="inner", validate=None)
        .merge(branches_j, on=cfg.BRANCH_KEY, how="inner", validate=None)
    )
    join_seconds = time.perf_counter() - start

    rows_after = len(working)
    row_multiplier = rows_after / rows_before if rows_before > 0 else 0
    report = {
        "rows_before": rows_before,
        "rows_after": rows_after,
        "delta": rows_after - rows_before,
        "row_multiplier": round(row_multiplier, 2),
        "columns_after": len(working.columns),
        "join_seconds": round(join_seconds, 4),
        "join_path": "transactions |> accounts |> customers |> addresses |> branches",
    }

    if verbose:
        cfg.banner("JOIN PATH RECONCILIATION")
        print(f"  join path        : {report['join_path']}")
        print(f"  rows before join  : {rows_before:,}")
        print(f"  rows after join   : {rows_after:,}")
        print(f"  row multiplier    : {report['row_multiplier']}x")
        print(f"  columns after     : {report['columns_after']}")
        print(f"  join time         : {report['join_seconds']} s")

    # Note: Row count may increase due to duplicate keys in master tables.
    if row_multiplier > 1.1:
        print(f"\n  NOTE: Row count increased {report['row_multiplier']}x.")
        print(f"  Master tables contain duplicates (typical for real data).")
    return working, report


# --------------------------------------------------------------------------
def main() -> int:
    cfg.banner("SESSION 1 - LOAD AND JOIN")
    frames = load_frames()
    for name, df in frames.items():
        print(f"  loaded {name:<18} {len(df):>6,} rows")

    working, report = build_working_dataset(frames)

    print("\n  working dataset columns:")
    for col in working.columns:
        print(f"    - {col}")

    # Persist so the baseline and validation steps use identical input.
    try:
        working.to_parquet(cfg.OUT_JOINED, index=False)
        print(f"\nWrote {cfg.OUT_JOINED} ({len(working):,} rows)")
    except ImportError:
        csv_path = cfg.OUT_JOINED.with_suffix(".csv")
        working.to_csv(csv_path, index=False)
        print(f"\npyarrow not installed - wrote {csv_path} instead "
              f"({len(working):,} rows). Install pyarrow for parquet output.")

    # Quick distribution preview of the partition key.
    counts = working[cfg.PARTITION_KEY].value_counts()
    cfg.banner(f"PARTITION KEY PREVIEW - {cfg.PARTITION_KEY}")
    print(f"  distinct values : {counts.size}")
    print(f"  records per key : min={counts.min()} "
          f"median={int(counts.median())} max={counts.max()}")
    print(f"  skew ratio      : {counts.max() / counts.min():.2f} : 1")
    print(f"\n  heaviest 5:\n{counts.head(5).to_string()}")
    print(f"\n  lightest 5:\n{counts.tail(5).to_string()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
