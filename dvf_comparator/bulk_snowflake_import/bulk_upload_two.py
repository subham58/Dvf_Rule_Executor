import pandas as pd
import random
import math
from datetime import datetime, timedelta
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

conn = snowflake.connector.connect(
    user="demo",
    password="demo",
    account="demo",
    warehouse="demo",
    database="demo",
    schema="demo",
)
print("✅ Connection established")

total_rows = 10
batch_size = 20
cutoff = 9  # rows before this are common
batches = math.ceil(total_rows / batch_size)

today = datetime.strptime("24-06-2025", "%d-%m-%Y")
currency_options = ["CHF", "EUR", "GBP", "JPY", "USD"]
types = ["MUNI", "Agency", "Treasury", "Corporate"]


total_rows = 1_000
batch_size = 200
cutoff = 800  # rows before this are common
batches = math.ceil(total_rows / batch_size)

today = datetime.strptime("24-06-2025", "%d-%m-%Y")
currency_options = ["CHF", "EUR", "GBP", "JPY", "USD"]
types = ["MUNI", "Agency", "Treasury", "Corporate"]


def random_date(start, end):
    delta = end - start
    return start + timedelta(days=random.randint(0, delta.days))


for i in range(batches):
    start = i * batch_size
    current_batch_size = min(batch_size, total_rows - start)

    # Shared fields
    isins = [
        f"{random.choice(currency_options)}{random.randint(1000000, 9999999)}"
        for _ in range(current_batch_size)
    ]
    currencies = [
        random.choice(currency_options) for _ in range(current_batch_size)
    ]
    cic = [
        f"CIC-{currency[:2]}-XX-{random.randint(10000, 99999)}-{random.randint(2015, 2025)}"
        for currency in currencies
    ]
    bond_type = [random.choice(types) for _ in range(current_batch_size)]
    trade_date = [today.strftime("%d-%m-%Y")] * current_batch_size
    issue_date = [
        random_date(datetime(2015, 1, 1), today).strftime("%d-%m-%Y")
        for _ in range(current_batch_size)
    ]
    maturity_date_raw = [
        random_date(today, datetime(2055, 1, 1))
        for _ in range(current_batch_size)
    ]
    maturity_date = [d.strftime("%d-%m-%Y") for d in maturity_date_raw]
    face_value = [1000] * current_batch_size

    if start + current_batch_size <= cutoff:
        # ✅ Same data for both tables
        trade_price = [
            round(random.uniform(900, 1100), 2)
            for _ in range(current_batch_size)
        ]
        coupon = [
            round(random.uniform(4.0, 9.0), 2)
            for _ in range(current_batch_size)
        ]
        yield_rate = [
            round(random.uniform(5.0, 9.5), 2)
            for _ in range(current_batch_size)
        ]
        convexity = [
            round(random.uniform(4.0, 9.0), 2)
            for _ in range(current_batch_size)
        ]
        duration = [
            round(random.uniform(1.0, (maturity - today).days / 365.0), 2)
            for maturity in maturity_date_raw
        ]

        df_common = pd.DataFrame(
            {
                "ISIN": isins,
                "CIC": cic,
                "TYPE": bond_type,
                "CURRENCY_ISSUE": currencies,
                "TRADE_DATE": trade_date,
                "ISSUE_DATE": issue_date,
                "MATURITY_DATE": maturity_date,
                "FACE_VALUE": face_value,
                "TRADE_PRICE": trade_price,
                "COUPON": coupon,
                "YIELD": yield_rate,
                "DURATION": duration,
                "CONVEXITY": convexity,
            }
        )

        write_pandas(
            conn,
            df_common,
            table_name="TR_DATA1",
            auto_create_table=(i == 0),
        )
        write_pandas(
            conn,
            df_common,
            table_name="TR_DATA2",
            auto_create_table=(i == 0),
        )
        print(f"✅ Batch {i+1} inserted (shared rows)")

    else:
        # ✅ Diverged data for each table
        def build_diverged_df():
            return pd.DataFrame(
                {
                    "ISIN": isins,
                    "CIC": cic,
                    "TYPE": bond_type,
                    "CURRENCY_ISSUE": currencies,
                    "TRADE_DATE": trade_date,
                    "ISSUE_DATE": issue_date,
                    "MATURITY_DATE": maturity_date,
                    "FACE_VALUE": face_value,
                    "TRADE_PRICE": [
                        round(random.uniform(900, 1100), 2)
                        for _ in range(current_batch_size)
                    ],
                    "COUPON": [
                        round(random.uniform(4.0, 9.0), 2)
                        for _ in range(current_batch_size)
                    ],
                    "YIELD": [
                        round(random.uniform(5.0, 9.5), 2)
                        for _ in range(current_batch_size)
                    ],
                    "DURATION": [
                        round(
                            random.uniform(
                                1.0, (maturity - today).days / 365.0
                            ),
                            2,
                        )
                        for maturity in maturity_date_raw
                    ],
                    "CONVEXITY": [
                        round(random.uniform(4.0, 9.0), 2)
                        for _ in range(current_batch_size)
                    ],
                }
            )

        df1 = build_diverged_df()
        df2 = build_diverged_df()

        write_pandas(
            conn, df1, table_name="TR_DATA1", auto_create_table=False
        )
        write_pandas(
            conn, df2, table_name="TR_DATA2", auto_create_table=False
        )
        print(f"✅ Batch {i+1} inserted (diverged rows)")
