#!/usr/bin/env bash

# Set Java environment variables based on OS
if [ -z "$JAVA_HOME" ]; then
  if [[ "$(uname)" == "Darwin" ]]; then
    # macOS: use /usr/libexec/java_home
    java_dir=$(/usr/libexec/java_home 2>/dev/null)
    if [ -n "$java_dir" ]; then
      export JAVA_HOME="$java_dir"
      echo "JAVA_HOME was not set. Setting it to $JAVA_HOME (macOS)"
    else
      echo "Warning: Could not determine JAVA_HOME using /usr/libexec/java_home."
      # exit 1
    fi
  else
    # Assume Linux
    java_dir="/usr/lib/jvm/java-17-openjdk-amd64"
    if [ -d "$java_dir" ]; then
      export JAVA_HOME="$java_dir"
      echo "JAVA_HOME was not set. Setting it to $JAVA_HOME (Linux)"
    else
      echo "Warning: JAVA_HOME path '${java_dir}' does not exist."
      # exit 1
    fi
  fi
else
  echo "JAVA_HOME is already set to $JAVA_HOME"
fi
echo "JAVA_HOME: [${JAVA_HOME}]"

python_location=$(which python3)
# Ensure Python3 is executable
if [ ! -x "${python_location}" ]; then
    echo "Error: python3 is not executable. Please check the file permissions."
    exit 1
fi

# Set Python environment variables
python_version=$(python3 -V)
echo "PYTHON VERSION: [${python_version}]"
echo "PYTHON LOCATION: [${python_location}]"
export APP_NAME="dvf-rule-executor"
export APP_ROOT_DIR="${PWD}"
export PYTHONPATH="${APP_ROOT_DIR}:${PYTHONPATH}"
echo "PYTHONPATH: [${PYTHONPATH}]"