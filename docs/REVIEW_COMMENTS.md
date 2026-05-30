## Review Comments
ITERATION 1
 - [Done] create a logger module and import in all files - copy module dvf-kernel
 - [Done] Use logger instead of print
 - [Done] payload should take the name of the algorithm from outside - default to CBC
 - [Done] column threshold comparison implementation done
 - [Done] Implementation of mutually exclusive appraoch for argparse in app.py
 - [Done] Create a generic function for summary data for both engine
 - [Done] Created a base connection class to dynamically handle all database connection types.
 - [Done] Introduced __ensure__ using a private variable to enforce connection usage within a with block.
 - [DONE] Pyspark cbc should be optimized with finding replacement of .collect()
 - [DONE] dvf script should run even if only config pass - no commandline argument
 - [DONE] dvf script should run with config pass + commandline argument which will override config
 - [DONE] if select columns are different (config-file vs command-line) from check columns, give user the option to override
 - [DONE] test with snowpark as well
 - [DONE] Make the cbc algorithm work on different names for the same column - i.e. column alias
 - [DONE] Add name of the email recipients in the log
 - [DONE] Show time summary at the end of script run
    - total time taken by the script
    - time taken by each section
 - [DONE] Detailed Summary toward the end of script
 - [DONE] mask password before printing
 - [DONE] remove default values section from yml - replace its mechanism with overrides
 - [DONE] add assert_config_prequisites to ensure mandatory config arguments and their datatypes - based on algorithms
 - [DONE] Naming consistency on - source_1 vs source_one, etc. - P only for report and config
 - [DONE] API vs DB
 - [DONE] DB vs DB
 - [DONE] P1 - Create a unique directory in /tmp/dvf_rule_executor/{uuid}/ for writing excel file, log, etc. Clean after successful run
 - [DONE] If engine is not supported for a particular strategy then dvf Should throw error - eg snowpark engine with API vs DB
 - [DONE] Config add key "strategy": "DB/DB", "DB/API", "API/API"
 - [DONE] Config add key "engine": "snowpark"
 - [DONE] Check engine compatibility with the strategy
 - [LATER] Check API data reader with Authentication
 - [DONE] Log should only log a lot in verbose mode
 - Fixed the WARN messages printed by Spark engine
 - Print the DF details such as - column names, column count, row count, memory occupied in RAM, time taken to fetch, 1 data preview row(Optional)
 - [DONE] Fixed naming convention for source_one, etc, in the summary
 - [DONE] Make DVF library structure - so that it can run in a Jupyter notebook as well
   - Create functions for interacting with config
   - Library Use Case: Write a How-To doc for the users on how to get started with dvf-rule-executor
      - All users are python developers - create accordingly
 - [DONE/BASIC_SUMMARY_ADDED_IN_MAIL_THREAD] Email summary - when was the report generated, brief of the data, etc.
 - Peer review of the code
 - [DONE] Test cases for all rules, strategies and engine.
 - [DONE] Regression Test Cases
 - [DONE] Add Pandas engine
 - Check for the report changes that Prashank has discussed with Risk Team of Wamco
 - Run Stats history
 - [DONE] Add constants.py for constants variables/keywords to be fetched
 - [DONE] Replace logic/algo with loop.

 ITERATION 2
 - [DONE] Remove dist folder - it occupies 600MB
 - [DONE] Remove dvf_comparator.egg-info if not required
 - [COMPLICATIONS] Create a "build" folder and store all build related files inside it. Eg - setup.py, etc.
   keeping setup.py inside dvf_build/ complicates packaging, because setuptools assumes that the package (dvf_comparator/) lives next to setup.py, not outside.
   The most reliable and standard solution is to flatten your structure so setup.py (or pyproject.toml) lives at the project root, next to your package.
   find_packages() automatically detects dvf_comparator/ because it’s at the same level.
   We don’t need weird hacks like where="..".
   It’s the standard layout for PyPI-compatible packaging.
   Tools like pip install ., python -m build, and twine upload will just work.

 - [DONE] remove username and passwords from the config files
 - [DONE] explain in the readme file why we need to copy .env.example file
 - [DONE] Add an option to take "--output-dir" and write the output/temp files inside that directory
 - [DONE] Delete all the parquet temp files after work is complete
 - [DONE] Report name: "report_{algorithm}_{TS in iso format}_{uuid}.xlsx"
     Eg:  report_cbc_2025-07-17T14:34:02_a2d451ad-7ab2-4ba6-8d06-5c9dd924dcc8.xlsx
 - [DONE] When creating intermittent parquet file inside "{output_dir}/tmp" create a folder using uuid and place all diff/source_1/source_2 files inside it.
 - [DONE] Give option to pass logging format from outside
 - [DONE] The user should have an option to log all print statements if required, using the "--verbose" flag. Or via env-var DEBUG=true.
 - [DONE] Print final rule config only in 2 cases - if verbose mode on or if error happened.
 - [DONE] Introduce a "strict" mode - will force user to put in all the required correct information.(If engines not passed, then strict error)
 - [DONE] In Error for not supported strategy -> Error occurred: Engine 'snowpark' is not supported for excel/excel strategy. Supported engines: spark, pandas
 - [DONE] Create a single dict for source information ->
   "source_one": {
      "columns": {
         "compare_cols": "coupon,price",
         "primary_key": "street_ticker"
      }
      "connection": {
         "type": "EXCEL",
         "values": {
            "file_path": "xlsx_source/security_master_1.xlsx"
      }
   }
 - Write and commit negative test cases
 - Allow composite primary keys when comparing data - i.e. primary key composed of more than 1 column
 - Split excel file in smaller excels if the file size is going to exceed 20MB and send the report in multiple emails. For example if a report is split in 3 parts then the subject of the email should along tell the part of the report being shipped (1/3), (2/3), (3/3).
 - [DONE] Neutralized floating-point noise (like 3.0200000000000005)/Made Spark behavior consistent with Pandas, Snowpark, etc.Ensured stable threshold comparison regardless of data source (Excel, Snowflake, etc.)


ITERATION 3
Attribution Summary Sheet
- [DONE] We want timestamp of dependent snapshot report fetched along with check columns
   we need to showcase exact timestamp of the snapshot we are comparing with.
   For example for a given check columns, from where the diff results has been computed - (Source[excel/api/DB]/diff snapshots), from which snapshot it
   is being taken
- [DONE] Source of data point of each RC
   Whether the computed diff was taken from Snapshot or Actual source - (Source[excel/api/DB])
   Table names
[HINT] pass rule_config_id in attr_excel generation for smooth ops for point 1 and 2
- [DONE] Environment information(Prod/beta/dev) - Whether we are running the comparator in Prod/beta/dev
- [DONE] Source of yml file executed Eg - snowflake_vs_snowflake_config.yml
- [DONE] attribution flag (True/False)
- [DONE] mode (strict/flexible)
- [DONE] Report exec time

Attribution Sheet
- [DONE] Fix Order of columns on attribution sheet
- [DONE] Single root cause column but reason should be in order as per dependency
- [DONE] If duration ->Coupon & Price -> Convexity & For a diff in duration, coupon & price are same, so we should not check the value of convexity
- [DONE] Remove Pink highlight for where column is not a part for attribution RC and Rootcause is UNKNOWN

PowerBI dash requirements
- [DONE] Add variance column for each diff
- [DONE] Add mapping table for columns
- [DONE] Metadata of rule run to be stored 

Iteration 4:
Priority
- [DONE] Provide default log format in argparse
- [DONE] Raname generic identifiers in rule-config-file yml
- [DONE] Rename security_cols to additional_cols
- [DONE] Give absolute address of files eg -> "file_path": "xlsx_source/security_master_1.xlsx"
- [DONE] Give name of the rule for which -> "Rule config validation passed successfully!" was printed in the log
- [DONE] Add yml details in excel, format it
- [DONE] TimeStamp in UTC/IST
- [DONE] Readme doc update
- [DONE] sync the excel table with proper data
- [DONE] Enable/disable attribution true/false
- [DONE] Email Subject
   DV Report - CBC - RC_NAME - DEV - DATE - PASS/FAIL
   Report Execution Start Time(Table)/Report Generation Time(Metadata)
- [DONE] Use datetime.isoformat
- [DONE] Summary Table
 - Records: Total
 - Records: Matching
 - Records: Mismatch
- [DONE] Order of cols Primary -> Compare cols -> Additional cols
- [DONE] Rename YML Source to Attribution Rule Config Source
- [DONE] Remove milliseconds from time(use datetime.timezone)
- [DONE] Add rule config name in excel
- [DONE] Add selected engine in uml table

LATER
- Improve logs
- User should be allowed to define a log config
  instead of passing --log-format "ts:%(asctime)s.%(msecs)03d, sev:%(levelname)s, file:%(pathname)s, line:%(lineno)d, msg: %(message)s"
- Add mechanism to store and fetch secrets instead of reading from .env file
- Print the command line at the start which was used to execute the current diff
- We need different timeframe/lookback_time for different input data points -- ideally create an attribution config and pass it at runtime
- Join the log statements ->
  - Loaded Excel data into Pandas DataFrame successfully.
  - Source_two fetched in 0.22s.
- Order of Additional cols(as a whole Package) flexibility
- Default(nprod/prod) or (Dev/beta/prod) for execution env to be taken