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

"""Tests for planning and running cleans from Python."""

import pyarrow as pa
import pytest

from hudi import (
    HudiCleanPlan,
    HudiCleanResult,
    HudiCoreError,
    HudiReadOptions,
    HudiTable,
)

SCHEMA = pa.schema([("id", pa.string()), ("city", pa.string()), ("ts", pa.int64())])


def rows(*items):
    ids, cities, ts = zip(*items)
    return pa.table({"id": ids, "city": cities, "ts": ts}, schema=SCHEMA)


def create(path, retained):
    return HudiTable.create(
        str(path),
        record_key="id",
        partition_by="city",
        ordering_fields="ts",
        hudi_options={"hoodie.clean.commits.retained": retained},
    )


def parquet_files(path):
    return sorted(p.name for p in path.glob("*/*.parquet"))


def test_plan_and_run_a_clean(tmp_path):
    path = tmp_path / "trips"
    table = create(path, "1")
    commits = [table.upsert(rows(("a", "sf", ts))).requested_time for ts in range(1, 5)]
    before = parquet_files(path)
    assert len(before) == 4

    plan = table.plan_clean()
    assert isinstance(plan, HudiCleanPlan)
    assert plan.earliest_commit_to_retain == commits[3]
    # The version before the earliest commit retained stays too.
    (partition, names), *others = plan.files_to_delete.items()
    assert not others
    assert [any(c in n for n in names) for c in commits] == [True, True, False, False]
    assert plan.files_kept_by_savepoints == {}
    assert parquet_files(path) == before

    (cleaned,) = table.clean()
    assert isinstance(cleaned, HudiCleanResult)
    assert cleaned.instant_time > commits[3]
    assert cleaned.earliest_commit_to_retain == commits[3]
    assert cleaned.files_deleted == plan.files_to_delete
    assert parquet_files(path) == sorted(set(before) - set(names))
    assert table.clean() == []

    latest = pa.Table.from_batches(HudiTable(str(path)).read())
    assert latest.select(["id", "ts"]).to_pylist() == [{"id": "a", "ts": 4}]
    with pytest.raises(HudiCoreError):
        HudiTable(str(path)).read(HudiReadOptions().with_as_of_timestamp(commits[0]))


def test_clean_keeps_savepointed_files(tmp_path):
    path = tmp_path / "trips"
    table = create(path, "1")
    first = table.upsert(rows(("a", "sf", 1))).requested_time
    table.create_savepoint()
    for ts in range(2, 5):
        table.upsert(rows(("a", "sf", ts)))
    ((_, (kept,)),) = table.plan_clean().files_kept_by_savepoints.items()
    assert first in kept
    table.clean()
    assert kept in parquet_files(path)

    table.delete_savepoint(first)
    ((_, deleted),) = table.clean()[0].files_deleted.items()
    assert deleted == [kept]


def test_pending_clean_runs_its_stored_plan(tmp_path):
    path = tmp_path / "trips"
    HudiTable.create(
        str(path),
        record_key="id",
        partition_by="city",
        ordering_fields="ts",
        metadata_table_enabled=False,
    )
    table = HudiTable(str(path), {"hoodie.clean.commits.retained": "1"})
    for ts in range(1, 5):
        table.upsert(rows(("a", "sf", ts)))
    before = {file: file.read_bytes() for file in path.glob("*/*.parquet")}
    (first,) = table.clean()
    # Back to a clean that stopped before its first delete.
    for file, data in before.items():
        file.write_bytes(data)
    timeline = path / ".hoodie" / "timeline"
    (completed,) = timeline.glob(f"{first.instant_time}_*.clean")
    completed.unlink()

    # The default policy retains every commit here.
    table = HudiTable(str(path))
    assert table.plan_clean().files_to_delete == {}
    assert table.clean() == [first]
    assert len(parquet_files(path)) == 2


def test_clean_refuses_a_retention_of_zero(tmp_path):
    table = create(tmp_path / "trips", "0")
    table.append(rows(("a", "sf", 1)))
    with pytest.raises(HudiCoreError, match="hoodie.clean.commits.retained"):
        table.clean()
