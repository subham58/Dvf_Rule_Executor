# Installing and Running dvf.py

# must have python3 install in system

# must have jdk install , if not use below cmnds to install and set java env
sudo apt-get update
sudo apt-get install -y openjdk-17-jdk-headless

# Setting up Java env variables
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="${JAVA_HOME}/bin:${PATH}"

### install virtual env
python3 -m venv venv

### activate virtual env
source venv/bin/activate

### install python requirements
pip3 install -r requirements.txt

### sets up Java and Python environments (JAVA_HOME, PYTHONPATH, etc.) depending on OS
source set_dvf_env.sh

### COPY .env file
### Why copy `.env.example`?
### The `.env.example` file contains a template of all required environment variables without exposing sensitive values.  
### You should copy it to a `.env` file and fill in your local or production-specific secrets.
cp .env.example .env


## run the app
python dvf_comparator/app.py --engine pandas --rule-config-file ./dvf_comparator/sample_ymls/excel_vs_excel_config.yml --rule-config-name RC_Convexity --run-attribution True --attribution-mode flexible --output-dir dvf_executor_reports

## Available options
Option	Description
--engine	Execution engine: spark or snowpark or pandas
--rule-config-file	Path to YAML or JSON config file
--rule-config-id ID/Name of Rule config
--verbose [Log print - (DEBUG,INFO, WARNING, ERROR)]
--output-dir directory of output where excel files will be stored
--run-attribution [True/False]
--attribution-mode [Strict/Flexible]
--timeframe [2h/30m/1d]
--log format Format of log to be given by user (ts:%%(asctime)s.%%(msecs)03d, sev:%%(levelname)s, file:%%(pathname)s, line:%%(lineno)d, msg: %%(message)s)
--log-datefmt Custom log date format (default: ISO8601-like) - %Y-%m-%dT%H:%M:%S%z 
--override -Override specific config values dynamically (e.g., override source_one_connection.connectionvalues.user=new_user)

## Using override to Modify Configuration on the Fly
python dvf_comparator/app.py \
  --engine spark \
  --rule-config-file sample_ymls/snowflake_vs_snowflake_config.yml \
  --override source_one_connection.connectionvalues.user=a

## Notes:
Use dot notation to override nested config values.
Keys should reflect the path inside your YAML or JSON structure.
The override keyword must come after all flags.

# Example
What You Want to Override	Example Override Syntax
Snowflake user	source_one_connection.connectionvalues.user=xyz
Rule threshold	rules.0.threshold=0.95
Custom expression	rules.1.expression=src.col1 = tgt.col1