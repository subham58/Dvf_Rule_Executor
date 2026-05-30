"""
Define your package configs
"""
import os
from setuptools import setup, find_packages

setup(
    name="dvf_comparator",
    version="0.1.0",
    description="Data Validation Framework Comparator for Spark, Snowpark, and other engines",
    author="WAMCO",
    packages=find_packages(include=["dvf_comparator", "dvf_comparator.*"]),
    install_requires=[
        "boto3==1.38.25",
        "botocore==1.38.25",
        "certifi==2025.4.26",
        "cffi==1.17.1",
        "charset-normalizer==3.4.2",
        "cloudpickle==3.0.0",
        "cryptography==45.0.3",
        "et_xmlfile==2.0.0",
        "filelock==3.18.0",
        "idna==3.10",
        "jmespath==1.0.1",
        "openpyxl==3.1.5",
        "packaging==25.0",
        "platformdirs==4.3.8",
        "protobuf==5.29.5",
        "pycparser==2.22",
        "PyJWT==2.10.1",
        "pyOpenSSL==25.1.0",
        "pyspark==3.5.4",
        "pandas==2.3.0",
        "numpy==2.2.6",
        "python-dateutil==2.9.0.post0",
        "python-dotenv==1.1.0",
        "pytz==2025.2",
        "PyYAML==6.0.2",
        "requests==2.32.3",
        "s3transfer==0.13.0",
        "six==1.17.0",
        "snowflake-connector-python[pandas]==3.15.0",
        "snowflake-snowpark-python==1.32.0",
        "sortedcontainers==2.4.0",
        "tomlkit==0.13.2",
        "typing_extensions==4.13.2",
        "tzdata==2025.2",
        "tzlocal==5.3.1",
        "urllib3",  # no version pinned — you can pin if needed
        "xlsxwriter==3.2.5",
        "duckdb==1.3.1",
    ],
    python_requires=">=3.7",
    include_package_data=True,
    entry_points={
        "console_scripts": ["dvf-comparator = dvf_comparator.app:main"]
    },
    long_description=(
        open("README.md", encoding="utf-8").read()
        if os.path.exists("README.md")
        else ""
    ),
    long_description_content_type="text/markdown",
    classifiers=[
        "Programming Language :: Python :: 3",
        "Operating System :: OS Independent",
    ],
)
