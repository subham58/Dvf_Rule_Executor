import math
import random
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd

conn = snowflake.connector.connect(
    user="demo",
    password="demo",
    account="demo",
    warehouse="demo",
    database="demo",
    schema="demo",
)
print("✅ Connection established")


total_rows = 100000
batch_size = 10000
cutoff = 50000  # Rows after this will have different values
batches = math.ceil(total_rows / batch_size)

global_index = 0

for i in range(batches):
    current_batch_size = min(batch_size, total_rows - global_index)

    # Generate same TICKER/CUSIP for both tables
    ticker_range = [
        f"TCKR_{global_index + j + 1}" for j in range(current_batch_size)
    ]
    cusip_range = [
        f"CUSIP_{global_index + j + 1}" for j in range(current_batch_size)
    ]

    if global_index + current_batch_size <= cutoff:
        # ✅ Shared rows — identical in both tables
        coupon_range = [
            round(random.uniform(1, 1.2), 1) for _ in range(current_batch_size)
        ]
        price_range = [
            round(random.uniform(20, 20.2), 1)
            for _ in range(current_batch_size)
        ]
        duration_range = [
            round(random.uniform(1, 3), 2) for _ in range(current_batch_size)
        ]

        df = pd.DataFrame(
            {
                "TICKER": ticker_range,
                "CUSIP": cusip_range,
                "COUPON": coupon_range,
                "PRICE": price_range,
                "DURATION": duration_range,
            }
        )

        write_pandas(
            conn, df, table_name="STRESS_DATA1", auto_create_table=(i == 0)
        )
        write_pandas(
            conn, df, table_name="STRESS_DATA2", auto_create_table=(i == 0)
        )
        print(f"✅ Batch {i+1} inserted (shared rows)")

    else:
        # ✅ Diverged rows — same TICKER/CUSIP, but different coupon/price/duration
        df1 = pd.DataFrame(
            {
                "TICKER": ticker_range,
                "CUSIP": cusip_range,
                "COUPON": [
                    round(random.uniform(1, 1.2), 1)
                    for _ in range(current_batch_size)
                ],
                "PRICE": [
                    round(random.uniform(20, 20.2), 1)
                    for _ in range(current_batch_size)
                ],
                "DURATION": [
                    round(random.uniform(1, 3), 2)
                    for _ in range(current_batch_size)
                ],
            }
        )

        df2 = pd.DataFrame(
            {
                "TICKER": ticker_range,  # ✅ Same
                "CUSIP": cusip_range,  # ✅ Same
                "COUPON": [
                    round(random.uniform(1, 1.2), 1)
                    for _ in range(current_batch_size)
                ],
                "PRICE": [
                    round(random.uniform(20, 20.2), 1)
                    for _ in range(current_batch_size)
                ],
                "DURATION": [
                    round(random.uniform(1, 3), 2)
                    for _ in range(current_batch_size)
                ],
            }
        )

        write_pandas(
            conn, df1, table_name="STRESS_DATA1", auto_create_table=(i == 0)
        )
        write_pandas(
            conn, df2, table_name="STRESS_DATA2", auto_create_table=(i == 0)
        )
        print(f"✅ Batch {i+1} inserted (diverged rows)")

    global_index += current_batch_size
