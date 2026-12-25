#!/usr/bin/env bash
# Throwaway: summarizes one wheel build. Args: label start_epoch end_epoch disk_before_kb
set -uo pipefail
label=$1; t0=$2; t1=$3; disk0=$4
mem="$RUNNER_TEMP/mem.json"
touch "$mem.stop"
sleep 3
disk1=$(df -Pk . | awk 'NR==2{print $3}')
mkdir -p out
whl=$(ls dist/*.whl | head -1)
python - "$whl" "$label" "$((t1 - t0))" "$(( (disk1 - disk0) / 1024 ))" "$mem" > out/result.txt <<'EOF'
import json, os, sys, zipfile
whl, label, secs, disk_mb, mem = sys.argv[1:]
z = zipfile.ZipFile(whl)
unpacked = sum(i.file_size for i in z.infolist())
lib = max((i.file_size for i in z.infolist() if i.filename.endswith((".so", ".pyd"))), default=0)
m = json.load(open(mem)) if os.path.exists(mem) else {}
print(f"label={label}")
print(f"wheel={os.path.basename(whl)}")
print(f"wheel_mb={os.path.getsize(whl) / 1e6:.2f}")
print(f"unpacked_mb={unpacked / 1e6:.2f}")
print(f"lib_mb={lib / 1e6:.2f}")
print(f"build_s={secs}")
print(f"disk_growth_mb={disk_mb}")
for k, v in m.items():
    print(f"{k}={v}")
EOF
df -h . >> out/result.txt
cp "$mem.timeline" out/mem-timeline.txt 2>/dev/null || true
cat out/result.txt
{ echo '```'; cat out/result.txt; echo '```'; } >> "$GITHUB_STEP_SUMMARY"
