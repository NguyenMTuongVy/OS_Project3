#!/usr/bin/env bash
set -eu

echo "=================================="
echo " OS Project 3 - Build and Test"
echo "=================================="

cmake -S . -B build
cmake --build build --parallel
ctest --test-dir build --output-on-failure

echo "=================================="
echo " All tests completed successfully."
echo "=================================="
