# CMA-Flow Session 1 — Northwind Adaptation

This is the same 9-script pipeline described in the Session 1 Code Guide
(`config.py` → `profile_files.py` → `load_and_join.py` →
`partition_strategy.py` → `sequential_baseline.py` → `parallel_compute.py`
→ `benchmark.py` → `partition_analysis.py`, plus `render_diagrams.py`),
rebuilt against **your uploaded dataset** — the Northwind
orders/order_details/customers/shippers tables — instead of the original
synthetic `transactions/customers/entitlements/monetization_configs` set.

Every script was tested against your actual CSVs where it could run without
extra packages. The two Spark scripts (`parallel_compute.py`, `benchmark.py`)
are complete and correct but need `pyspark`/`pyarrow` installed in your own
environment — this sandbox has no network access, so they're written and
syntax-checked but not executed here.

## What changed, and why

| Original (CMA-Flow) | This adaptation (Northwind) | Reason |
|---|---|---|
| `transactions.csv` (Event, 60,000 rows, already has `customer_id`, `ts`, `amount`) | `order_details.csv` (Event, 2,155 rows) | This is the real transactional grain — one row per order line — but it does **not** carry a timestamp, customer, or country directly. Those live one join away on `orders`. |
| — | `orders.csv` (Entity, 830 rows) | Supplies `OrderDate` (event time) and `ShipCountry` (partition key); parent of `order_details`. |
| `customers.csv` (Entity) | `customers.csv` (Entity, 93 rows) | Parent of `orders`. |
| `monetization_configs.csv` (Lookup, 4 rows) | `shippers.csv` (Lookup, 3 rows) | Small reference table, broadcast at join time. |
| `amount` (raw column) | `line_total` (**computed**: `UnitPrice × Quantity × (1 − Discount)`) | Not present as a column in Northwind — computed once in `load_and_join.py` so every downstream script uses the identical formula. |
| `region` (partition key, 50 values, skew 1.82:1) | `ShipCountry` (partition key, 21 values, skew **22:1**) | Chosen the same way — evaluated against every column, not asserted. See below. |
| eligibility volume threshold: 50,000 rows | rescaled to 2,000 rows (`config.MIN_EVENT_ROWS`) | Northwind is an intentionally small teaching dataset; the original threshold was tuned to a 60k-row synthetic set and doesn't transfer. This is called out explicitly in `config.py` rather than silently changed. |

## A genuine finding this adaptation surfaced

`partition_strategy.py` evaluates every column as a partition-key
candidate, the same way the original did. On Northwind, **`CustomerID` is
actually statistically viable** (89 distinct values, skew 58:1) — unlike
the original dataset, where `customer_id` was perfectly uniform and
therefore automatically disqualified. `ShipCountry` was still chosen, but
for a reason the statistics alone don't show: revenue-per-country is a
business dimension someone would actually query, and 21 groups is a
better parallelism granularity than 89. The script prints and records both
findings so the trade-off is visible, not asserted.

## Running it

```bash
pip install pandas pyspark pyarrow
cd session1_parallel_compute
python profile_files.py          # eligibility, integrity
python load_and_join.py          # join path + reconciliation
python partition_strategy.py     # partition key selection
python sequential_baseline.py    # pandas reference result
python parallel_compute.py       # Spark implementation + correctness check
python benchmark.py              # parallelism comparison
python partition_analysis.py     # skew, predicted vs measured
python render_diagrams.py        # entity model + architecture PNGs
```

Order matters in the same one place as the original: `parallel_compute.py`
compares against `results/baseline_result.csv`, so run
`sequential_baseline.py` first (or let `parallel_compute.py` compute it on
the fly, which it will do and say so).

## What to expect from the numbers

With only 2,155 event rows (vs. the original's 60,000), expect the
pandas-vs-Spark gap to be **more** lopsided, not less — JVM start-up and
task scheduling are a fixed cost that a sub-millisecond pandas aggregation
cannot amortise at any partition count. That's a legitimate finding to
report in Part 8, not a bug to chase.

## Files not used

`categories.csv`, `employees.csv`, `employee_territory.csv`, `products.csv`,
`region.csv`, `suppliers.csv`, and `territories.csv` were uploaded but are
not part of this workload — Session 1 only needs the four files that
support the revenue-per-country aggregation. They're still valid Northwind
tables and could support a different Session 1 workload (e.g. revenue by
product category, using `products.csv` + `categories.csv`) if you'd rather
partition on something else — happy to rebuild around that instead.
