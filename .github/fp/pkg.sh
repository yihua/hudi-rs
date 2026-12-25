#!/usr/bin/env bash
# Throwaway: sdist and hudi-core .crate checks for the branch, plus whether the
# tests compile from a published hudi-core .crate.
set -uo pipefail
repo=$(pwd); out="$repo/out"; mkdir -p "$out"
cp lock/Cargo.lock Cargo.lock
export CARGO_TARGET_DIR="$repo/target"
report() { echo "$*" | tee -a "$out/result.txt" >> "$GITHUB_STEP_SUMMARY"; }

# sdist of the branch, then build, install and import from it.
maturin sdist -m python/Cargo.toml --out sd >/dev/null
f=$(ls sd/*.tar.gz)
report "sdist bytes=$(stat -c %s "$f") files=$(tar tzf "$f" | wc -l) testdata_files=$(tar tzf "$f" | grep -c '/crates/test/data/' || true) core_tests_files=$(tar tzf "$f" | grep -c '/crates/core/tests/' || true)"
python3 -m venv v
start=$(date +%s)
if v/bin/pip install -q "$f" > "$out/sdist-install.log" 2>&1; then
  report "sdist build_and_install_secs=$(( $(date +%s) - start )) $(v/bin/python -c 'import hudi; print("import_ok datafusion_source=" + str(hasattr(hudi, "HudiDataFusionDataSource")))' 2>&1 | tail -1)"
else
  tail -n 30 "$out/sdist-install.log"; report "sdist INSTALL_FAILED"
fi

# hudi-core .crate of the branch, verified.
start=$(date +%s)
if cargo package -p hudi-core > "$out/package.log" 2>&1; then v=verified; else v=VERIFY_FAILED; tail -n 30 "$out/package.log"; fi
crate=$(ls target/package/hudi-core-*.crate | head -1)
report "crate hudi-core bytes=$(stat -c %s "$crate") files=$(cargo package --list -p hudi-core 2>/dev/null | wc -l) tests_files=$(cargo package --list -p hudi-core 2>/dev/null | grep -c '^tests/' || true) $v verify_secs=$(( $(date +%s) - start ))"

# Do the tests compile from a .crate? Today's published one, then the branch's.
test_compile() { # name crate_file
  local d="$RUNNER_TEMP/tc-$1"; mkdir -p "$d"; tar xzf "$2" -C "$d"
  local src; src=$(ls -d "$d"/hudi-core-*/ | head -1)
  local has_tests; has_tests=$(ls "$src" | grep -c '^tests$' || true)
  local dev; dev=$(grep -c 'hudi-test' "$src/Cargo.toml" || true)
  ( cd "$src" && cargo test --no-run --lib > "$out/tc-$1-lib.log" 2>&1 ); local lib=$?
  ( cd "$src" && cargo test --no-run --tests > "$out/tc-$1-all.log" 2>&1 ); local all=$?
  report "test-compile $1 tests_dir=$has_tests hudi_test_in_manifest=$dev lib_exit=$lib all_exit=$all"
  for k in lib all; do
    report "  $k errors: $(grep -E '^error(\[E[0-9]+\])?:' "$out/tc-$1-$k.log" | sort | uniq -c | sort -rn | head -5 | tr '\n' ';')"
  done
}
pub=$(curl -fsSL -A 'fp-measure' https://crates.io/api/v1/crates/hudi-core | python3 -c 'import json,sys; print(json.load(sys.stdin)["crate"]["max_stable_version"])')
curl -fsSL -A 'fp-measure' -o "$RUNNER_TEMP/pub.crate" "https://static.crates.io/crates/hudi-core/hudi-core-$pub.crate"
report "published hudi-core version=$pub bytes=$(stat -c %s "$RUNNER_TEMP/pub.crate")"
test_compile "published-$pub" "$RUNNER_TEMP/pub.crate"
test_compile branch "$crate"
