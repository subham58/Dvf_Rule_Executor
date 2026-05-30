"""
---

## 🧑‍🏫 How to Use `dvf_comparator`

A Python package to run Data Validation Framework (DVF) rules (e.g., CBC, Z-Score) across engines like **Snowpark** and **Spark**.

---

### 📦 Installation

#### ✅ From Private Gemfury (or any private PyPI-compatible repo)

```bash
pip install dvf_comparator \
  --extra-index-url https://<DEPLOY_TOKEN>@pypi.fury.io/<your_username>/
```

This will:

* Download the package from your private repo
* Install all required dependencies (`pandas`, `snowflake`, `pyspark`, etc.)
* Set up the `dvf-comparator` CLI command

---

## 🧪 Option 1: Library Usage (Recommended for Automation)

Use it from your own Python scripts:

```python
from dvf_comparator.runner import run_comparator

run_comparator(
    engine="snowpark",  # or "spark"
    rule_config_file="dvf_comparator/sample_ymls/snowflake_vs_snowflake_config.yml",
    override=[
        "column_thresholds.coupon=2.01",
        "source_one_connection.connectionvalues.user=my_user",
        "source_one_connection.connectionvalues.password=****"
    ]
)
```

---

## 🖥️ Option 2: CLI Usage

After install, run via command line:

```bash
dvf-comparator \
  --engine spark \
  --rule-config-file path/to/config.yml \
  override rules.threshold=0.9 source_one_connection.connectionvalues.user=abc
```

> 📌 Use `override` to pass dynamic changes to config values using dot notation.

---

## 🧰 Configuration Files

You must provide a **YAML config file** like:

```
# ============================================================================
# Configuration for DVF Rule Executor - Sample CBC Rule Comparison
# ============================================================================

# ----------------------------------------------------------------------------
# List the Engine supported for this yml
strategy: "SNOWFLAKE/SNOWFLAKE"
engine_supported: "snowpark,spark,pandas"
# ----------------------------------------------------------------------------

# ----------------------------------------------------------------------------
# The algorithm used for comparison.
# Supported values: cbc (Column-Based Comparison), null_check, threshold_check, etc.
# This determines the type of logic that will be applied to source data.
# ----------------------------------------------------------------------------
algorithm: cbc

# ----------------------------------------------------------------------------
# Global threshold to apply when comparing numeric columns between sources.
# If a column-specific threshold is not defined in `column_thresholds`,
# this value will be used as the default allowable difference.
# ----------------------------------------------------------------------------
global_threshold: 0.09

# ----------------------------------------------------------------------------
# Define individual thresholds for specific columns.
# These override the global threshold on a per-column basis.
# The difference between corresponding values in source1 and source2
# should not exceed the defined threshold.
column_thresholds:
  coupon: 2.01    # Acceptable numeric difference for the 'coupon' column
  price: 0.05
  # yield: 0.1
  # duration: 0.2
# ----------------------------------------------------------------------------

# ----------------------------------------------------------------------------
# Source One (Primary) Data Configuration
# ----------------------------------------------------------------------------
source_one_data:
  # Comma-separated list of columns to be validated for comparison.
  check_columns: "coupon,price"

  # Column(s) used as keys to match records between the two data sources.
  # Can be a single key or multiple comma-separated keys.
  key_columns: "street_ticker"

  # SQL query to extract data from source one. This can contain template
  # variables that get replaced during runtime using default_values.
  sql: SELECT street_ticker, coupon, price
        FROM dvf_test.security_master_1


# ----------------------------------------------------------------------------
# Source One Connection Configuration
# Defines how to connect to the first database.
# ----------------------------------------------------------------------------
source_one_connection:
  # Type of database: Options include SNOWFLAKE, POSTGRES, ORACLE, etc.
  db_type: SNOWFLAKE

  # Actual connection values required to connect to the source database.
  # These are often filled from environment variables or secrets.
  connectionvalues:
    user: dvf
    account: SOFT_PARTNER
    database: DVF
    role: DVF
    warehouse: DVF
    password: 123

# ----------------------------------------------------------------------------
# Source Two (Secondary) Data Configuration
# Structure is identical to source_one_data.
# ----------------------------------------------------------------------------
source_two_data:
  check_columns: "coupon,price"
  key_columns: "street_ticker"
  sql: SELECT street_ticker, coupon, price
        FROM dvf_test.security_master_2


# ----------------------------------------------------------------------------
# Source Two Connection Configuration
# ----------------------------------------------------------------------------
source_two_connection:
  db_type: SNOWFLAKE
  connectionvalues:
    user: dvf
    account: SOFT_PARTNER
    database: DVF
    role: DVF
    warehouse: DVF
    password: 123

# ----------------------------------------------------------------------------
# Notification Settings
# Used to send comparison results via email to the desired recipients.
# ----------------------------------------------------------------------------
notification_details:
  # Email subject line.
  subject: CBC Check Report Notification

  # List of recipient email addresses.
  recipients:
    - subham.mohanty@geminisolutions.com
    # - Prakhar.Gupta@Geminisolutions.com

# ----------------------------------------------------------------------------
# SMTP Configuration for sending emails.
# ----------------------------------------------------------------------------
email_configuration:
  smtp_server: geminisolutions-com.mail.protection.outlook.com
  smtp_port: 25
  from: dqa@geminisolutions.com


```

Sample configs are available in:

```
dvf_comparator/sample_ymls/
```

---

## 🧠 Override Examples

| What You Want to Change | Syntax                                                 |
| ----------------------- | ------------------------------------------------------ |
| Snowflake username      | `source_one_connection.connectionvalues.user=new_user` |
| Rule threshold          | `rules.0.threshold=0.8`                                |
| Z-score limit           | `rules.1.zscore_limit=5.5`                             |

---

## 📤 Output & Reports

* Excel reports are saved to:

```
tmp/dvf_executor_reports/<uuid>_excel_report.xlsx
```

* If `tmp/` doesn’t exist, it will be created automatically.
* You can customize output directory in future versions.

---

## 🛠 Common Errors

| Error                     | Reason                        | Fix                                  |
| ------------------------- | ----------------------------- | ------------------------------------ |
| `ModuleNotFoundError`     | Package not installed in venv | Reinstall using `pip install`        |
| `KeyError: override path` | Invalid dot path in override  | Double check YAML key path           |
| `No module named ...`     | Missing module in package     | Check if directory has `__init__.py` |

---

## 🧼 Uninstalling

```bash
pip uninstall dvf_comparator
```

---

## 🆘 Need Help?

* Raise a ticket or reach out to the DVF team.
* Include:

  * Engine used
  * Config file path
  * Exact command run
  * Error logs (if any)

---
"""
