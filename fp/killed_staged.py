# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""A writer process killed in the middle of a write, and the way out of the wait."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time

import pyarrow as pa
from hudi import HudiCreateHandle, HudiTable, HudiWriteStatus


def rows(*pairs, keys=False):
    ids = pa.array([k for k, _ in pairs], pa.string())
    columns = {"id": ids, "value": pa.array([v for _, v in pairs], pa.int64())}
    return pa.table({"_hoodie_record_key": ids, **columns} if keys else columns)


def stages(uri, saved):
    """Starts a commit, stores two files, saves the statuses, and hangs."""
    table = HudiTable(uri)
    instant = table.start_commit("upsert")
    statuses = []
    for i, pairs in enumerate([[("a", 1), ("b", 2)], [("c", 3)]]):
        handle = HudiCreateHandle(
            uri,
            hudi_options=table.hudi_options(),
            storage_options=table.storage_options(),
            data_schema=table.get_schema(),
            instant=instant,
            partition_path="",
            file_id=f"group-{i}",
            write_token=f"{i}-1-0",
            task_partition_id=i,
        )
        handle.create_marker()
        handle.write(rows(*pairs, keys=True))
        statuses.append(handle.close().to_json())
    with open(saved, "w") as out:
        json.dump(statuses, out)
    print(instant, flush=True)
    time.sleep(600)


def attempt(name, call):
    try:
        print(f"{name}: OK {call()}")
    except Exception as error:
        print(f"{name}: {type(error).__name__}: {error}")


def upsert(uri):
    attempt("upsert", lambda: HudiTable(uri).upsert(rows(("z", 9))))


def start(uri):
    attempt("start_commit", lambda: HudiTable(uri).start_commit("upsert"))


def rollback(uri, instant):
    attempt("rollback", lambda: HudiTable(uri).rollback(instant))


def recommit(uri, instant, saved):
    table = HudiTable(uri)
    with open(saved) as source:
        statuses = [HudiWriteStatus.from_json(status) for status in json.load(source)]
    attempt("recommit", lambda: table.recommit(instant, statuses, table.get_schema()))


def read(uri):
    found = pa.Table.from_batches(HudiTable(uri).read()).to_pylist()
    print(sorted((row["id"], row["value"]) for row in found))


def step(*args):
    done = subprocess.run(
        [sys.executable, __file__, *args], capture_output=True, text=True, timeout=300
    )
    assert done.returncode == 0, done.stderr
    print("   ", done.stdout.strip(), flush=True)
    return done.stdout.strip()


def files_of(uri, instant):
    found = []
    for folder, _, names in os.walk(uri):
        found += [os.path.relpath(os.path.join(folder, n), uri) for n in names if instant in n]
        if instant in folder:
            found += [os.path.relpath(os.path.join(folder, n), uri) for n in names if instant not in n]
    return sorted(set(found))


def killed(table_type, options):
    uri = f"{tempfile.mkdtemp()}/t"
    table = HudiTable.create(
        uri, record_key="id", ordering_fields="value", table_type=table_type, **options
    )
    table.append(rows(("seed", 0)))
    del table
    saved = f"{uri}-statuses.json"
    writer = subprocess.Popen(
        [sys.executable, __file__, "stages", uri, saved], stdout=subprocess.PIPE, text=True
    )
    instant = writer.stdout.readline().strip()
    assert len(instant) == 17
    writer.send_signal(signal.SIGKILL)
    assert writer.wait() == -signal.SIGKILL
    assert os.path.exists(f"{uri}/.hoodie/.heartbeat/{instant}")
    return uri, instant, saved


SEED = [("seed", 0)]
STAGED = [("a", 1), ("b", 2), ("c", 3), ("seed", 0)]


def expire(uri, instant):
    old = time.time() - 11 * 60
    os.utime(f"{uri}/.hoodie/.heartbeat/{instant}", (old, old))


def case(name, *setup):
    print(f"\n=== {name}", flush=True)
    uri, instant, saved = killed(*setup)
    print(f"    T={instant}, files: {files_of(uri, instant)}")
    return uri, instant, saved


def main():
    files_only = dict(record_index_enabled=False, column_stats_enabled=False)
    setups = {"cow": ("cow", files_only), "mor": ("mor", files_only), "cow default": ("cow", {})}
    for label, setup in setups.items():
        uri, t, saved = case(f"{label}: heartbeat live, recommit at once", *setup)
        start_time = time.time()
        assert step("recommit", uri, t, saved).startswith("recommit: OK")
        print(f"    {time.time() - start_time:.1f} s after the kill")
        assert step("read", uri) == str(STAGED)
        assert step("upsert", uri).startswith("upsert: OK")

        uri, t, saved = case(f"{label}: heartbeat live, another write, then recommit", *setup)
        assert "HudiWriteConflictError" in step("upsert", uri)
        assert "HudiWriteConflictError" in step("start", uri)
        assert step("recommit", uri, t, saved).startswith("recommit: OK")
        assert step("read", uri) == str(STAGED)

        uri, t, saved = case(f"{label}: heartbeat live, rollback, then recommit", *setup)
        before = files_of(uri, t)
        assert "HudiWriteConflictError" in step("upsert", uri)
        assert step("rollback", uri, t) == "rollback: OK True"
        print(f"    rollback deleted: {sorted(set(before) - set(files_of(uri, t)))}")
        assert not [f for f in files_of(uri, t) if f.endswith(".parquet") and ".hoodie" not in f]
        assert "Error" in step("recommit", uri, t, saved)
        assert step("read", uri) == str(SEED)

        uri, t, saved = case(f"{label}: heartbeat expired, another write, then recommit", *setup)
        expire(uri, t)
        assert step("upsert", uri).startswith("upsert: OK")
        assert not [f for f in files_of(uri, t) if f.endswith(".parquet") and ".hoodie" not in f]
        assert "Error" in step("recommit", uri, t, saved)
        assert step("read", uri) == str([("seed", 0), ("z", 9)])

        uri, t, saved = case(f"{label}: heartbeat expired, start_commit, then recommit", *setup)
        expire(uri, t)
        assert step("start", uri).startswith("start_commit: OK")
        assert step("recommit", uri, t, saved).startswith("recommit: OK")
        assert step("read", uri) == str(STAGED)
    print("\nALL CASES PASSED")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        globals()[sys.argv[1]](*sys.argv[2:])
    else:
        main()
