#!/usr/bin/env bash
# Throwaway: installs one wheel into a fresh venv, imports it and runs the write tests.
set -euo pipefail
whl=$(ls wheel/*.whl | head -1)
python -m venv "$RUNNER_TEMP/v"
if [ -x "$RUNNER_TEMP/v/Scripts/python.exe" ]; then py="$RUNNER_TEMP/v/Scripts/python.exe"; else py="$RUNNER_TEMP/v/bin/python"; fi
"$py" -m pip install -q "$whl" pytest pandas numpy
"$py" -c "import hudi, platform; from hudi import HudiDataFusionDataSource, HudiTable; print('import ok', getattr(hudi, '__version__', '?'), platform.machine())"
mkdir -p "$RUNNER_TEMP/t"
cp python/tests/test_table_write.py "$RUNNER_TEMP/t/"
cd "$RUNNER_TEMP/t"
"$py" -m pytest -q -p no:cacheprovider test_table_write.py 2>&1 | tail -5
