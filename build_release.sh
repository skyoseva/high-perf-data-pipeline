#!/bin/bash
set -e

echo "Building module in Release mode..."
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release --config Release -j --verbose