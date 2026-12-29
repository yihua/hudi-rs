<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Concurrency: writers, readers, threads and processes

## One writer per table

hudi-rs supports one writer per table at a time. Writers in separate processes or on separate
machines, including Spark jobs writing the same table, are not coordinated, and running them at
the same time is not supported. On a table of version 8 or later:

- A write that finds another write still running raises `HudiWriteConflictError`. When two writes
  overlap, both can fail.
- A write detects another running write by its heartbeat, a file under `.hoodie/.heartbeat` that
  the running write keeps refreshing. A pending write whose heartbeat is missing, or older than
  10 minutes by default, is rolled back as failed. That includes a write still running in Spark
  with its default settings or in hudi-rs before 0.8.0, since those keep no heartbeat.

Run the writes of one table from one process, one after another.

### A pending rollback of a completed write

A write can fail with `pending rollback <R> targets completed instant <T>`. This happens when another
writer took a running write for a failed one and rolled it back, but stopped after that write had
completed. Until it is cleared, `append`, `upsert`, `update`, `delete` and `overwrite` fail. **Do not
clear it with a Spark write:** if `<T>` is the last completed write, Spark finishes the rollback and
deletes the rows of `<T>`, although that write reported success. If another write completed after
`<T>`, the Spark write fails and deletes nothing.

If you started the rollback of `<T>` in Spark, to remove `<T>`, finish it there: call
`rollback_to_instant` for `<T>` again. This works only if no other write completed after `<T>`.

Otherwise stop all writers, staged commits and compactions too, and look in `.hoodie/timeline` for
`<R>.rollback.inflight`. A rollback stores that file before it deletes anything.

**It is not there:** no file of `<T>` is deleted. Delete `<R>.rollback.requested`, then run the write
that failed with the error. Do not run `<T>` again: it is complete.

**It is there:** files of `<T>` may be deleted. A read does not always show this: it can succeed with
rows of `<T>` missing, or with the old value of an updated key. Do all of these steps before any other
write:

1. Delete `<R>.rollback.requested` and `<R>.rollback.inflight`, both. With only one of them deleted,
   the loss stays hidden.
2. If the table has a metadata table, [rebuild it](#rebuild-the-metadata-table), also when a read
   succeeds. The rollback may have changed only a part of it, and a repeated delete can then do
   nothing without an error.
3. Run the write `<T>` again. `get_history()` shows its operation.
   - Repeat an upsert, update, delete or overwrite as it was.
   - Write the rows of an `append` with `upsert`, so that rows that are still there are not stored
     twice. If it appended keys that were already in the table, an upsert would change those rows too:
     append only the rows that are missing.
4. If other writes completed after `<T>`, a Spark insert of step 2 included, step 3 may have undone a
   part of them. Run them again too, in their order and in the same way.
5. Read the table and check the rows of `<T>`.

### Rebuild the metadata table

The rebuild uses two Spark procedures, which take the name of a table in Spark's catalog. It drops the
record index, which hudi-rs creates by default and does not build again. Later upserts and deletes then
find the rows by scanning the stored keys, which takes longer on a large table.

1. Stop all writers.
2. Call Spark's `delete_metadata_table` procedure.
3. If the table is not partitioned, look for a `.hoodie_partition_metadata` file in its root folder.
   A Spark write that stores rows creates it. If it is missing, do one Spark insert with
   `hoodie.metadata.enable=false`. Without the file, reads return no rows after the next step.
4. Call Spark's `create_metadata_table` procedure.
5. Read the table with and without `hoodie.metadata.enable=false`. Both must return the same rows.

## Compaction beside writes

Compaction can run beside writes. Within one process,
[background compaction](maintenance.md#compact-automatically) runs while the handle that started it
keeps writing, one write at a time.

Compacting from a different process than the one that writes is not supported yet. It needs a lock
that works across processes, which hudi-rs does not have yet
([#1294](https://github.com/apache/hudi-rs/issues/1294)). Java Hudi needs such a lock for the same
setup too. Without the lock:

- An upsert that completes while the other process plans the compaction can be missing from the
  plan. The update can then disappear from reads, although both calls report success. A commit from
  either process can also compact the metadata table, which can lose track of an upsert's files in
  the same way.
- When two processes compact one table at once, the later one can delete files that the earlier one
  then commits, and reads of the table can fail.

To compact from a separate job, run it when no other process writes to or compacts the table. If the
job can run longer than its interval, make the next run wait for it to finish.

## Several handles or tables

Within one process, writes through any number of `HudiTable` handles of the same table are
serialized for their short commit steps only; that does not make concurrent writes safe
either, so keep to one write at a time per table there as well.

Writing to different tables concurrently is safe, from separate processes or from one process.
Each table mints its instant times in its own `hoodie.table.timeline.timezone`, whatever zone
the other tables written in the same process use.

## Readers alongside the writer

Reads are safe while a write runs, from any process. A read is pinned to the latest commit its
handle knows, and a commit becomes visible only once it completes, so a reader never sees a
partial write. A handle knows the commits that existed when it was opened, plus its own writes;
open a new handle to see later commits.

## Threads

A `HudiTable` must not be used from two threads while one of them writes: the write takes the
handle exclusively, and a call from another thread raises `RuntimeError` (`Already mutably
borrowed` for a read, `Already borrowed` for a write). Give each thread its own handle. Reads
and writes release the GIL while they run, so threads reading different handles run in parallel.

## Processes

`HudiTable`, `HudiReadOptions` and the other hudi objects cannot be pickled, so pass the table
URI to worker processes and open the table in each worker.

Start workers with the `spawn` or `forkserver` start method. A worker created with `fork`
after the parent has read or written a table hangs on its first hudi call, because the child
gets a copy of the binding's async runtime without the worker threads that run it. `fork` is the
default start method on Linux before Python 3.14, so set the method explicitly:

<!-- docs-test: script -->
```python
import multiprocessing as mp
import tempfile

import pyarrow as pa
from hudi import HudiReadOptions, HudiTable


def count_rows(args):
    base_uri, city = args
    table = HudiTable(base_uri)  # each worker opens its own handle
    batches = table.read(HudiReadOptions(filters=[("city", "=", city)]))
    return city, sum(b.num_rows for b in batches)


if __name__ == "__main__":
    base_uri = f"{tempfile.mkdtemp()}/trips"
    table = HudiTable.create(base_uri, record_key="uuid", partition_by="city")
    table.append(pa.table({"uuid": ["a", "b", "c"], "city": ["sf", "sf", "nyc"]}))
    print(len(table.read()))  # the parent has used hudi before starting workers

    with mp.get_context("spawn").Pool(2) as pool:
        print(sorted(pool.map(count_rows, [(base_uri, "sf"), (base_uri, "nyc")])))
```

```text
2
[('nyc', 1), ('sf', 2)]
```
