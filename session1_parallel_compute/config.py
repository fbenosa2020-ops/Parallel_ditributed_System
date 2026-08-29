"""
Shared configuration for MIT 261 Session 1 - CMA-Flow parallel compute,
adapted to a synthetic Finance dataset with customers, accounts, loans, and transactions.

Every script in this folder imports from here so that the dataset paths,
partition key, metric field, and benchmark settings are defined exactly
once. Changing a value here changes it for the baseline, the parallel
implementation, the benchmark, and the partition analysis together, which
is what keeps the benchmark conditions comparable.

Adaptation notes (original dataset -> this dataset)
----------------------------------------------------
The original CMA-Flow dataset had a single flat "transactions" table with
customer_id, ts, and amount as raw columns. This Finance dataset provides
the same pattern: transactions.csv is the Event (50,000 rows of financial
transactions), with Amount as the raw metric field and TransactionDate as
the timestamp. The join chain connects transactions through accounts to
customers and branches for dimensional context.

Author  : <student name>
Course  : MIT 261 - Parallel and Distributed Systems
Session : 1 - Foundations in In-Memory Cluster Compute
"""
from pathlib import Path

# --------------------------------------------------------------------------
# Paths
# --------------------------------------------------------------------------
# config.py lives in the session1_parallel_compute/ workspace directory.
REPO_ROOT = Path(__file__).resolve().parent
SESSION_DIR = REPO_ROOT
DATA_DIR = SESSION_DIR / "Datasets"
RESULTS_DIR = SESSION_DIR / "results"
DOCS_DIR = REPO_ROOT / "docs"
ARCH_DIR = REPO_ROOT / "architecture"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------------------------------
# Input files
# --------------------------------------------------------------------------
# Role classification follows the Session 1 activity sheet:
#   Event    - transactional or time-stamped records
#   Entity   - master or dimension data
#   Lookup   - small reference tables (do NOT count towards the 3-file minimum)
#
# transactions is the transactional grain (50,000 rows of financial transactions).
# accounts is the immediate parent that supplies the partition key (Country via join).
# customers provides customer demographics. branches is a 50-row lookup, broadcast.
FILES = {
    "transactions": {"file": "transactions.csv", "role": "Event"},
    "accounts": {"file": "accounts.csv", "role": "Entity"},
    "customers": {"file": "customers.csv", "role": "Entity"},
    "addresses": {"file": "addresses.csv", "role": "Entity"},
    "branches": {"file": "branches.csv", "role": "Lookup"},
}

# This dataset uses standard NULL representation (empty fields are nulls).
# No special string-based null marker is needed.
NA_VALUES = []


def path_for(name: str) -> Path:
    """Absolute path of one of the input files."""
    return DATA_DIR / FILES[name]["file"]


# --------------------------------------------------------------------------
# Workload definition
# --------------------------------------------------------------------------
# Country is chosen as the partition key because addresses.Country provides
# real, measured skew for partition_analysis.py to observe, whereas CustomerID
# and BranchID are close to uniform. Country cardinality supports parallelism
# without trivializing per-partition work.
PARTITION_KEY = "Country"
METRIC_FIELD = "Amount"              # raw transaction amount (no computation needed)
EVENT_TIME_FIELD = "TransactionDate"

# Join keys
TRANSACTION_KEY = "TransactionID"
ACCOUNT_ORIGIN_KEY = "AccountOriginID"   # source account for the transaction
CUSTOMER_KEY = "CustomerID"
ADDRESS_KEY = "AddressID"
BRANCH_KEY = "BranchID"

# --------------------------------------------------------------------------
# Benchmark settings
# --------------------------------------------------------------------------
PARTITION_SETTINGS = (2, 4, 8)   # bounded parallelism conditions to compare
BENCHMARK_REPEATS = 3            # runs per condition; median is reported
BASELINE_REPEATS = 5
CHOSEN_PARTITIONS = 4            # best setting, used for the final output

# Numeric tolerance for the correctness check. Spark sums each partition
# independently and then combines, so the addition order differs from
# pandas and tiny floating-point residuals are expected and acceptable.
TOLERANCE = 1e-6

# --------------------------------------------------------------------------
# Eligibility threshold
# --------------------------------------------------------------------------
# The activity sheet specifies at least 50,000 event rows. This Finance
# dataset provides exactly 50,000 transactions, meeting the requirement.
MIN_EVENT_ROWS = 50_000

# --------------------------------------------------------------------------
# Spark settings
# --------------------------------------------------------------------------
SPARK_APP_NAME = "MIT261-Session1-CMA-Flow-Finance"
SPARK_MASTER = "local[*]"
SPARK_DRIVER_MEMORY = "2g"
SPARK_SHUFFLE_PARTITIONS = "8"

# Files small enough to broadcast to every worker rather than shuffle.
# accounts = 1,667 rows, customers = 1,111 rows, addresses = varies, branches = 50 rows.
BROADCAST_FILES = ("accounts", "customers", "addresses", "branches")

# --------------------------------------------------------------------------
# Output artifacts
# --------------------------------------------------------------------------
OUT_PROFILE = RESULTS_DIR / "file_profile.json"
OUT_JOINED = RESULTS_DIR / "working_dataset.parquet"
OUT_BASELINE = RESULTS_DIR / "baseline_result.csv"
OUT_BENCHMARK = RESULTS_DIR / "session1_benchmark.csv"
OUT_PARTITIONS = RESULTS_DIR / "partition_sizes.csv"
OUT_FINAL = RESULTS_DIR / "country_revenue.parquet"
OUT_VALIDATION = RESULTS_DIR / "validation_report.json"
OUT_STRATEGY = RESULTS_DIR / "partition_strategy.json"


def build_spark():
    """Create the SparkSession used by every parallel script."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master(SPARK_MASTER)
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def banner(title: str) -> None:
    """Consistent section heading for console output."""
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)
