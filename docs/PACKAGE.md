# 📆 DVF Comparator — Developer Package Guide

This document outlines the **steps for developers** to create, build, version, and distribute the `dvf_comparator` Python package for both internal and external users.

---

## 🔧 1. Project Structure (Expected)

```
dvf_rule_executor/
│
├── dvf_comparator/                  # All source code (must follow this structure)
│   ├── __init__.py
│   ├── app.py                       # Main library entry point
│   ├── runner.py                    # For programmatic usage
│   ├── help_guide/
│   │   └── guide_cli.py             # Help CLI utility
│   └── ... (engine, server, etc.)
│
├── requirements.txt                # All dependencies (strictly pinned)
├── setup.py                        # Package metadata and config
├── MANIFEST.in                     # Include data files like YAMLs, JARs
├── README.md                       # End-user guide
├── docs/
│   └── PACKAGE.md                  # This file (dev packaging guide)
├── sample_ymls/
├── spark_jars/
└── ...
```

---

## 🏗️ 2. Build the Package

Make sure `setuptools`, `wheel`, and `build` are installed:

```bash
pip install setuptools wheel build
```

Then from the project root:

```bash
python -m build
```

This creates:

```
dist/
  ├— dvf_comparator-<version>.whl
  └— dvf_comparator-<version>.tar.gz
```

> ✅ The `.whl` is the preferred format for installation.

---

## 📝 3. Package Metadata (`setup.py`)

Key fields:

* `name="dvf_comparator"`
* `version="0.1.0"` → Update manually when changes are made
* `packages=find_packages(include=["dvf_comparator", "dvf_comparator.*"])`
* `install_requires=[...]` → Sync with `requirements.txt`
* `entry_points`:

  ```python
  entry_points={
      "console_scripts": [
          "dvf-comparator = dvf_comparator.app:main",
          "dvf-help = dvf_comparator.help_guide.guide_cli:main"
      ]
  }
  ```

---

## 📄 4. Include Non-Code Files

### Add `MANIFEST.in`

```ini
include README.md
include requirements.txt
recursive-include dvf_comparator/sample_ymls *.yml
recursive-include dvf_comparator/spark_jars *.jar
```

> These files are needed during runtime or for templates.

---

## 🚀 5. Distribute the Package

### ✅ Option A: **Gemfury (or any private PyPI-compatible repo)**

#### Upload:

```bash
curl -F package=@dist/dvf_comparator-0.1.0-py3-none-any.whl https://<username>:<push_token>@push.fury.io/<username>/
```

#### Install:

```bash
pip install dvf_comparator \
  --extra-index-url https://<DEPLOY_TOKEN>@pypi.fury.io/<USERNAME>/
```

---

### ❌ Option B: Gitea with pip — **Not reliable**

We initially tried:

```bash
pip install "dvf_comparator @ git+https://gitea.company.com/team/repo.git@main"
```

❌ **Problems**:

Gitea needs:

** Public access or access tokens (most orgs don't allow public)
** Git-authenticated pip support, which breaks inside internal or CI/CD setups
** Pip clone can’t access private Gitea unless .netrc/SSH is configured, which breaks portability
** Also, pip install @ git+... skips .whl and directly installs from source — slower and less cacheable



---

## ✅ 6. Version Management

Update manually in `setup.py`:

```python
version="0.2.0"
```

Then rebuild:

```bash
python -m build
```

You can optionally rename files for semantic versions if needed:

```bash
mv dist/dvf_comparator-0.2.0.whl dist/dvf_comparator-latest.whl
```

---

## 🦐 7. Local Installation

Install the built package into your virtual environment:

```bash
pip install dist/dvf_comparator-0.2.0-py3-none-any.whl
```

---

## 🦼️ 8. Uninstalling the Package

```bash
pip uninstall dvf_comparator
```

---

## 📂 9. Where is the Package Installed?

In your venv:

```
<venv>/lib/pythonX.Y/site-packages/dvf_comparator/
```

---

## 📄 10. Guide Users (Post-Install)

* Run CLI directly:

```bash
dvf-comparator --engine spark --rule-config-file path/to/config.yml --override[Optional]
dvf-comparator --engine snowpark   --rule-config-file snowflake_vs_snowflake_config.yml --override source_one_connection.connectionvalues.user=test_user
```

* View help:

```bash
dvf-help --rules
dvf-help --connectors
```

* Use programmatically:

```python
from dvf_comparator.runner import run_comparator

run_comparator(
    engine="snowpark",
    rule_config_file="dvf_comparator/sample_ymls/snowflake_vs_snowflake_config.yml",
    override=["column_thresholds.coupon=2.01"]
)
```

---

## 🖚 Summary

| Step                 | Tool/Command                        |
| -------------------- | ----------------------------------- |
| Build package        | `python -m build`                   |
| Install locally      | `pip install dist/<your-wheel>.whl` |
| Push to Gemfury      | `fury push dist/<your-wheel>.whl`   |
| Install from Gemfury | `pip install --extra-index-url ...` |
| Uninstall            | `pip uninstall dvf_comparator`      |
