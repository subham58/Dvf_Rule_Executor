#!/usr/bin/env bash

# ============================================================================
# Test Case: CBC Rule - Snowflake vs Snowflake using Snowpark Engine
# Description: This test verifies execution using a YAML-based config.
# ============================================================================

# Get script name
basename=$(basename "$0")
echo "🧪 Running test case: $basename"

# Make sure the script is executable (good for CI checks)
if [ ! -x "$0" ]; then
    echo "❌ Error: $basename is not executable. Please check file permissions."
    exit 1
fi

# Define paths
CONFIG_FILE="sample_ymls/snowflake_vs_singleStore_config.yml"
ENGINE="snowpark"

# Check if config file exists
if [ ! -f "$CONFIG_FILE" ]; then
    echo "❌ Error: Config file '$CONFIG_FILE' not found."
    exit 1
fi

# Run the application
echo "🚀 Executing: ./app.py --engine $ENGINE --rule-config-file $CONFIG_FILE"
./app.py --engine "$ENGINE" --rule-config-file "$CONFIG_FILE"
status=$?

# Check exit code
if [ $status -ne 0 ]; then
    echo "❌ Test case FAILED: $basename (exit code: $status)"
    exit $status
else
    echo "✅ Test case PASSED: $basename"
    exit 0
fi
