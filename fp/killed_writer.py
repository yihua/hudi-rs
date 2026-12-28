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

import os
import re
import signal
import subprocess
import sys
import tempfile
import time

import pyarrow as pa
from hudi import HudiReadOptions, HudiTable

BASE, BIG = 1000, 2_000_000


def rows(ids, value):
    return pa.table(
        {"id": [f"k{i:09d}" for i in ids], "value": pa.array([value] * len(ids), pa.int64())}
    )


def killed(uri, verb):
    ids = range(0, BIG) if verb == "upsert" else range(BASE, BASE + BIG)
    batch = rows(ids, 2)
    table = HudiTable(uri)
    print("ready", flush=True)
    getattr(table, verb)(batch)


def write(uri):
    try:
        HudiTable(uri).upsert(rows([10**8], 3))
        print("WRITE OK")
    except Exception as error:
        print(f"{type(error).__name__}: {error}")


def pending(uri):
    print(HudiTable(uri).pending_commits())


def rollback(uri, instant):
    start = time.time()
    print(f"{HudiTable(uri).rollback(instant)} in {time.time() - start:.2f} s")


def read(uri):
    for metadata in ("true", "false"):
        options = HudiReadOptions(hudi_options={"hoodie.metadata.enable": metadata})
        found = pa.Table.from_batches(HudiTable(uri).read(options)).select(["id", "value"])
        values = {}
        for value in found["value"].to_pylist():
            values[value] = values.get(value, 0) + 1
        distinct = len(set(found["id"].to_pylist()))
        print(f"metadata={metadata} rows={found.num_rows} distinct={distinct} by_value={dict(sorted(values.items()))}")


def step(*args):
    """Runs one step in a new process."""
    done = subprocess.run(
        [sys.executable, __file__, *args], capture_output=True, text=True, timeout=600
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def data_files(uri):
    found = set()
    for folder, _, names in os.walk(uri):
        if ".hoodie" not in folder.split(os.sep):
            found |= {n for n in names if "#" not in n and (".parquet" in n or ".log." in n)}
    return found


def pending_instant(uri):
    names = os.listdir(f"{uri}/.hoodie/timeline")
    for name in names:
        if name.endswith(".inflight") and "#" not in name:
            instant = name.split(".")[0]
            if not any(n.startswith(f"{instant}_") for n in names):
                return instant
    return None


def heartbeats(uri):
    folder = f"{uri}/.hoodie/.heartbeat"
    return sorted(os.listdir(folder)) if os.path.isdir(folder) else []


def case(table_type, verb, at):
    uri = f"{tempfile.mkdtemp()}/t"
    HudiTable.create(uri, record_key="id", table_type=table_type).append(rows(range(BASE), 1))
    before = data_files(uri)
    writer = subprocess.Popen(
        [sys.executable, __file__, "killed", uri, verb], stdout=subprocess.PIPE, text=True
    )
    assert writer.stdout.readline().strip() == "ready"
    while writer.poll() is None:
        instant = pending_instant(uri)
        if instant in heartbeats(uri) and (at == "fenced" or data_files(uri) - before):
            break
        time.sleep(0.002)
    writer.send_signal(signal.SIGKILL)
    assert writer.wait() == -signal.SIGKILL, "the write ended before it was killed"
    assert pending_instant(uri) == instant and instant in heartbeats(uri)
    print(f"\n=== {table_type} {verb}, killed once it was {at}; pending T={instant}")
    print(f"data files the killed write left: {len(data_files(uri) - before)}")

    refused = step("write", uri)
    print(f"(1) next write: {refused}")
    assert refused.startswith("HudiWriteConflictError"), refused
    time.sleep(15)
    again = step("write", uri)
    print(f"    15 s later: {again}")
    assert again.startswith("HudiWriteConflictError"), again
    print(f"(4) pending_commits(): {step('pending', uri)}")
    named = re.findall(r"\d{17}", refused)
    print(f"    instant times in the message: {named}")
    assert named == [instant]

    done = step("rollback", uri, named[0])
    print(f"(2) rollback(T): {done}")
    assert done.startswith("True")
    assert instant not in heartbeats(uri) and pending_instant(uri) is None
    left = data_files(uri) - before
    print(f"    left of the killed write: data files {sorted(left)}, heartbeats {heartbeats(uri)}")
    assert not left
    print("    read:", step("read", uri).replace("\n", "\n          "))

    wrote = step("write", uri)
    print(f"(3) next write: {wrote}")
    assert wrote == "WRITE OK"
    result = step("read", uri)
    print("    read:", result.replace("\n", "\n          "))
    expected = f"rows={BASE + 1} distinct={BASE + 1} by_value={{1: {BASE}, 3: 1}}"
    assert result.count(expected) == 2, result


if __name__ == "__main__":
    if len(sys.argv) > 1:
        globals()[sys.argv[1]](*sys.argv[2:])
    else:
        for at in ("fenced", "writing data"):
            for table_type, verb in (("cow", "append"), ("cow", "upsert"), ("mor", "upsert")):
                case(table_type, verb, at)
        print("\nALL CASES PASSED")
