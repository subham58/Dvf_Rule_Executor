# 📘 DVF Help Guide

## 🔧 Available Engines

- **snowpark**: For running rules on Snowflake using Snowpark API.
- **spark**: For running rules using Apache Spark.

## 🧠 Supported Algorithms (Rules)

| Rule Name     | Description                                                |
|---------------|------------------------------------------------------------|
| CBC           | Coupon-Based Comparison of pricing between sources         |
| PRICE_DIFF    | Compares price differences between sources                 |
| NULL_CHECK    | Checks for nulls in specific critical columns              |
| FORMAT_CHECK  | Validates format patterns for identifiers or dates         |

> ✅ You can extend this by adding:
> - RANGE_CHECK: Ensure value within a threshold
> - DUPLICATE_CHECK: Find duplicate rows by key
> - CUSTOM_EXPRESSION: Apply any user-defined expression

---

## 🌐 Supported Data Sources

### 🔹 Snowflake
- **Description**: Cloud-based data warehouse, ideal for scalable analytics.
- **Parameters**:
  - `user`, `password`
  - `account`, `role`, `database`, `schema`, `warehouse`

---

### 🔹 PostgreSQL / Oracle / MySQL
- **Description**: Traditional RDBMS used for transactional data storage.
- **Parameters**:
  - `host`, `port`, `user`, `password`, `database`, `query`, `driver`, `schema`

---

### 🔹 API
- **Description**: Connects to external APIs to fetch dynamic data.
- **Parameters**:
  - `url`, `method` (`GET` / `POST`), `headers`, `query_params`, `payload`, `auth`, `path_params`

---

## 🛠️ How to Run

```bash
# Using JSON file:
python app.py --engine snowpark --rule-config-file sample_configs/sf_vs_oracle_config.json

# Using inline JSON:
python app.py --engine spark --rule-config-data '{"rules": [...]}'

# View Help
python help/guide.py --rules
python help/guide.py --connectors
