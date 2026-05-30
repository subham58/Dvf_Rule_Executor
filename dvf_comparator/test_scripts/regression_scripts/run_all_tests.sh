#!/usr/bin/env bash

# ==============================================================================
# Master Test Runner for DVF Rule Executor
# Description: Executes all test case scripts and summarizes results
# ==============================================================================

TEST_DIR="./test_scripts/manual_scripts"
PASSED=0
FAILED=0

echo "📦 Running all regression test cases in: $TEST_DIR"
echo "--------------------------------------------"

# Find all test scripts (adjust the pattern if needed)
for test_script in "$TEST_DIR"/*.sh; do
    if [ -x "$test_script" ]; then
        echo "▶️ Running $test_script ..."
        "$test_script"
        status=$?
        if [ $status -eq 0 ]; then
            echo "✅ $test_script PASSED"
            PASSED=$((PASSED + 1))
        else
            echo "❌ $test_script FAILED (exit code: $status)"
            FAILED=$((FAILED + 1))
        fi
        echo "--------------------------------------------"
    else
        echo "⚠️ Skipping $test_script (not executable)"
    fi
done

# Summary
echo ""
echo "================== 📋 TEST SUMMARY =================="
echo "✅ Passed: $PASSED"
echo "❌ Failed: $FAILED"
echo "====================================================="

# Exit code: non-zero if any test failed
if [ $FAILED -gt 0 ]; then
    exit 1
else
    exit 0
fi
