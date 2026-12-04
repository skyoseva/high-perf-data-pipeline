#!/bin/bash
set -e

echo "Building module in Debug mode..."
cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug
cmake --build build-debug -j --verbose