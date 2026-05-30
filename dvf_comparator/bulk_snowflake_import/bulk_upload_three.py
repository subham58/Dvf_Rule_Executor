import pandas as pd
import random
import math
from datetime import datetime, timedelta
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

# ---------------- Snowflake Connection ----------------
conn = snowflake.connector.connect(
    user="demo",
    password="demo",
    account="demo",
    warehouse="demo",
    database="demo",
    schema="demo",
)
print("✅ Connection established")

# ---------------- Config ----------------
total_rows = 1000
batch_size = 200
batches = math.ceil(total_rows / batch_size)
today = datetime.strptime("24-06-2025", "%d-%m-%Y")

currency_options = ["CHF", "EUR", "GBP", "JPY", "USD"]
types = ["MUNI", "Agency", "Treasury", "Corporate"]
brokers = [f"Broker_{i}" for i in range(1, 6)]
portfolios = [f"Portfolio_{i}" for i in range(1, 6)]
counterparties = [f"CP_{i}" for i in range(1, 6)]
markets = ["US", "EU", "ASIA", "EMEA"]

# --- Define 5 fixed timestamps ---
timestamp_pool = [
    today + timedelta(hours=5),
    today - timedelta(days=1, hours=3),
    today + timedelta(days=10, hours=12),
    today - timedelta(days=50, hours=6),
    today + timedelta(days=100, hours=9),
]


# --- Helper functions ---
def random_date(start, end):
    delta = end - start
    return start + timedelta(days=random.randint(0, delta.days))


# list of base logical columns (around 36 → will give ~75 after src1/src2 split)
base_columns = (
    [
        "CIC",
        "TYPE",
        "CURRENCY_ISSUE",
        "TRADE_PRICE",
        "COUPON",
        "YIELD",
        "DURATION",
        "CONVEXITY",
        "FACE_VALUE",
        "ISSUE_DATE",
        "MATURITY_DATE",
    ]
    + [f"NUM_{i}" for i in range(1, 16)]
    + [f"TEXT_{i}" for i in range(1, 11)]
    + [f"RISK_SCORE_{i}" for i in range(1, 6)]
    + [f"PRICE_FACTOR_{i}" for i in range(1, 6)]
    + [f"YIELD_SPREAD_{i}" for i in range(1, 6)]
)

# --- Main batch insertion ---
for i in range(batches):
    start = i * batch_size
    current_batch_size = min(batch_size, total_rows - start)

    # Base identifiers
    street_ticker = [
        f"TICKER_{random.randint(1000,9999)}"
        for _ in range(current_batch_size)
    ]
    isins = [
        f"{random.choice(currency_options)}{random.randint(1000000, 9999999)}"
        for _ in range(current_batch_size)
    ]
    trade_timestamp = [
        random.choice(timestamp_pool).strftime("%d-%m-%Y %H:%M:%S")
        for _ in range(current_batch_size)
    ]

    core_data = {
        "STREET_TICKER": street_ticker,
        "ISIN": isins,
        "TRADE_TIMESTAMP": trade_timestamp,
    }

    # Generate src1/src2 values for each base column
    for col in base_columns:
        if (
            col.startswith("NUM_")
            or col.startswith("RISK_SCORE_")
            or col.startswith("PRICE_FACTOR_")
            or col.startswith("YIELD_SPREAD_")
        ):
            vals_src1 = [
                round(random.uniform(0, 1000), 2)
                for _ in range(current_batch_size)
            ]
            vals_src2 = [
                val + round(random.uniform(-5, 5), 2) for val in vals_src1
            ]
        elif col.startswith("TEXT_"):
            vals_src1 = [
                f"Text_{random.randint(1,100)}"
                for _ in range(current_batch_size)
            ]
            vals_src2 = [f"{val}_v2" for val in vals_src1]
        elif col in ["CIC", "TYPE", "CURRENCY_ISSUE"]:
            vals_src1 = [
                random.choice(types if col == "TYPE" else currency_options)
                for _ in range(current_batch_size)
            ]
            vals_src2 = [f"{val}_ALT" for val in vals_src1]
        elif col in ["ISSUE_DATE", "MATURITY_DATE"]:
            vals_src1 = [
                random_date(
                    datetime(2015, 1, 1), today + timedelta(days=3650)
                ).strftime("%d-%m-%Y")
                for _ in range(current_batch_size)
            ]
            vals_src2 = [
                random_date(
                    datetime(2015, 1, 1), today + timedelta(days=3650)
                ).strftime("%d-%m-%Y")
                for _ in range(current_batch_size)
            ]
        else:  # numeric financials
            vals_src1 = [
                round(random.uniform(1.0, 10.0), 2)
                for _ in range(current_batch_size)
            ]
            vals_src2 = [
                val + round(random.uniform(-1, 1), 2) for val in vals_src1
            ]

        core_data[f"{col}_SRC1"] = vals_src1
        core_data[f"{col}_SRC2"] = vals_src2

    df_batch = pd.DataFrame(core_data)

    write_pandas(
        conn, df_batch, table_name="TR_DATA1", auto_create_table=(i == 0)
    )
    print(f"✅ Batch {i+1} inserted")

print("✅ All batches inserted successfully into TR_DATA1")
