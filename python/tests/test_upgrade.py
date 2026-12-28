#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
"""Tables written by the published hudi 0.7.0 package work with this build."""

from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pytest

from hudi import HudiTable, HudiUnsupportedError

FIXTURES = Path(__file__).resolve().parents[2] / "crates/test/data/hudi_rs_0_7_0"
CITIES = {"a": "sf", "b": "sf", "d": "la"}
STORED_SETTINGS = (
    "hoodie.write.concurrency.mode",
    "hoodie.write.lock.provider",
    "hoodie.read.file.group.reader.version",
)


def batch(ids, value):
    cities = [CITIES[key] for key in ids]
    values = pa.array([value] * len(ids), pa.int64())
    return pa.table({"id": ids, "city": cities, "v": values})


def delete_a(table):
    partitioned = len(table.get_partition_schema()) > 0
    table.delete_keys([("a", "city=sf") if partitioned else "a"])


# name: (the call, the value of `v` by key after it)
OPERATIONS = {
    "read": (lambda table: None, {"a": 2, "b": 1}),
    "append": (
        lambda table: table.append(batch(["d"], 9)),
        {"a": 2, "b": 1, "d": 9},
    ),
    "upsert": (
        lambda table: table.upsert(batch(["a", "d"], 9)),
        {"a": 9, "b": 1, "d": 9},
    ),
    "update": (lambda table: table.update("v = 1", {"v": 7}), {"a": 2, "b": 7}),
    "delete": (lambda table: table.delete("v = 1"), {"a": 2}),
    "delete_keys": (delete_a, {"b": 1}),
    "compact": (lambda table: table.compact(), {"a": 2, "b": 1}),
}


def extract(name, folder):
    with ZipFile(FIXTURES / f"{name}.zip") as archive:
        archive.extractall(folder)
    return folder / name


def rows(path):
    batches = HudiTable(str(path)).read()
    return {row["id"]: row["v"] for batch in batches for row in batch.to_pylist()}


@pytest.mark.parametrize(
    "name, operation",
    [
        (f"{table_type}{variant}", operation)
        for table_type in ("cow", "mor")
        for variant in ("", "_no_metadata_table", "_stored_settings")
        for operation in OPERATIONS
        if table_type == "mor" or operation != "compact"
    ],
)
def test_table_written_by_0_7_0(name, operation, tmp_path):
    path = extract(name, tmp_path)
    call, expected = OPERATIONS[operation]
    if name.endswith("stored_settings") and operation != "read":
        with pytest.raises(HudiUnsupportedError, match="|".join(STORED_SETTINGS)):
            call(HudiTable(str(path)))
        assert rows(path) == {"a": 2, "b": 1}
        properties = path / ".hoodie/hoodie.properties"
        lines = properties.read_text().splitlines(keepends=True)
        properties.write_text(
            "".join(line for line in lines if not line.startswith(STORED_SETTINGS))
        )
    call(HudiTable(str(path)))
    assert rows(path) == expected
