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
the same time is not supported. **Two processes that write at the same time can both report success
while one loses rows.** An overwrite can also lose the rows it replaced. Set `LAZY` in every hudi-rs
process to have one of them refused instead, see [below](#detect-a-second-writer). By default:

- A write that starts while another process writes rolls that write back. The running write then
  raises `HudiWriteConflictError`, or reports success and loses its rows, because the rollback
  deletes its files. A Spark or Flink writer that sees a running hudi-rs write rolls it back too.
- When two hudi-rs writes start together, so that neither sees the other in time to roll it back, at
  least one of them raises `HudiWriteConflictError`. That is also so when they write different
  partitions. It holds for `append`, `upsert`, `delete` and `overwrite`, not for `start_commit`.

So after a `HudiWriteConflictError`, wait until the other write has finished before you write again.
A retry while it still runs rolls it back.

A single writer can get the error too: when a write was cancelled or its process was killed, a file of
it can reach the storage late, while the next write runs. The error then names a write that no longer
runs. Run the refused write again.

Writes that overlap in one process are detected on a table of version 8 or later: through separate
handles on the same path, at least one of them raises `HudiWriteConflictError`.

Run the writes of one table from one process, one after another. Hudi's Spark writer has the same
default.

### Detect a second writer

If a second hudi-rs process might write to the table by mistake, set
`hoodie.clean.failed.writes.policy` to `LAZY` in the options of every `HudiTable` that writes, in
every process:

```python
import tempfile

from hudi import HudiTable

uri = tempfile.mkdtemp() + "/trips"
HudiTable.create(uri, record_key="id")  # or use a table that exists already

table = HudiTable(uri, {"hoodie.clean.failed.writes.policy": "LAZY"})
```

The setting is not saved with the table. `HudiTable.create` accepts it in `hudi_options`, but it then
applies only to the table object that `create` returns, so pass it each time you open the table to
write.

**Do not add it to `.hoodie/hoodie.properties` of a table that Spark also writes.** Spark reads it
from there and then uses `LAZY` too. Spark under `LAZY` does not stop for a hudi-rs write
that is running, so both can report success while the rows of one are lost. With its default
setting, Spark rolls the hudi-rs write back, and that write can fail with an error, or report
success and lose its rows.

On a table of version 8 or later, a handle with this setting behaves as follows:

- A write that finds another write still running raises `HudiWriteConflictError`. When two writes
  overlap, both can fail.
- Each write keeps a heartbeat, a file under `.hoodie/.heartbeat`, and refreshes it while it runs.
  A pending write whose heartbeat is missing, or older than 10 minutes by default, is rolled back as
  failed. That includes a write still running in a hudi-rs process that did not set `LAZY`, in Spark
  with its default settings or in hudi-rs before 0.8.0, since those keep no heartbeat.
- Each write waits for one more storage request, which stores the heartbeat.

The setting also has an older key, `hoodie.cleaner.policy.failed.writes`, and the current key above
wins when both are set. If the table stores one value and you pass another, opening it therefore
depends on the keys:

- Both use the same key, current or older: any difference, except in upper and lower case, raises an
  error that names both values.
- The table stores the current key and you pass the older one: opening raises that error only when
  one of the two values is `LAZY`. Otherwise the table opens, since every other value leaves the
  detection off.
- The table stores the older key and you pass the current one: the table opens and your value is
  used.

A table stores the setting only when someone added it to the table's properties, or passed it to
`HudiTable.create` in hudi-rs 0.7.0 or earlier.

Check the spelling: any value other than `LAZY`, in either case, leaves the detection off without an
error. hudi-rs logs a warning for a value it does not know, but Python and C++ do not show it today.

This makes hudi-rs refuse to write beside a writer that keeps a heartbeat. It does not make Spark
refuse, and it does not let two processes write at once.

### After a write conflict

A refused `append`, `upsert`, `delete` or `overwrite` usually needs no cleanup. Wait until the other
write has finished, open the table again, and read it before you write the rows again.

The exception needs a second writer that does not check for others, such as Spark or an older hudi-rs,
and that took the same instant time, in the same millisecond. On a table with a metadata table, one of
these can then happen:

- Reads return rows of the refused write, so writing them again stores them twice. They can also show
  up only later, when older instants are archived.
- Reads miss rows of the other write.
- After a refused `append`, reads fail with a missing base file. The two files of the `append` on the
  timeline stay as well. While they are there, Spark can roll back the other, completed write and
  delete its rows, so delete them by the rule below before Spark writes.

In every case, look for the rows of the refused write before you write them again. Then read the table
with `hoodie.metadata.enable=false` as well. If the two reads differ, or the first one fails, stop all
writers and [rebuild the metadata table](#rebuild-the-metadata-table), and look for the rows once
more. Two reads that agree do not show that the rows are absent: both can return them.

A refused `commit` or `recommit` can need cleanup. Two processes that start a write in the same
millisecond can take the same instant time. If the other write completes, reads can return the rows
of the refused one too, so writing them again can store them twice. The refused write's two files on
the timeline can also make Spark roll back the other, completed write and delete its rows.

Once the other write has finished, call `rollback(instant)` on the `HudiTable` that started the
instant. If the other write completed with another action from the table below, the call raises an
error, but it removes the two files. Look in `.hoodie/timeline` to check that they are gone. If they
are not, follow the rule below.

After a restart, no `HudiTable` knows which files are the refused write's. Before Spark writes to the
table, stop all writers and look in `.hoodie/timeline` for the files that start with the instant
time. Delete the two files of the refused write only if both of these hold:

- A completed file is there, named `<instant>_<completion time>.<action>`, whose action is `commit`,
  `deltacommit` or `replacecommit`.
- No completed file has the action of the refused write. If one has, that may be your own commit:
  keep the files.

| The refused write | Its action | Its two files |
|---|---|---|
| Insert, upsert or delete, copy-on-write | `commit` | `<instant>.commit.requested`, `<instant>.inflight` |
| Insert, upsert or delete, merge-on-read | `deltacommit` | `<instant>.deltacommit.requested`, `<instant>.deltacommit.inflight` |
| Insert overwrite or partition delete | `replacecommit` | `<instant>.replacecommit.requested`, `<instant>.replacecommit.inflight` |

If Spark has already written, compare a read with `hoodie.metadata.enable=false`. When only that read
returns the missing rows, [rebuild the metadata table](#rebuild-the-metadata-table), then check for
rows stored twice. Rows whose files Spark has deleted cannot be brought back.

A `recommit` without statuses, as for a partition delete, can report success although the partition is
not deleted. This needs another write that took the same instant time, in the same millisecond, and
completed. It happens after a restart, or when the other write is a clustering. To check, open the
table again and look up the instant in `get_history()`. If no entry with that `requested_time` has your
operation as its `operation_type`, such as `DELETE_PARTITION`, run the write again under a new instant.

### A pending rollback of a completed write

A write can fail with `pending rollback <R> targets completed instant <T>`. This happens when one
process rolled back a write of another process, and stopped after that write had completed. Until it
is cleared, every hudi-rs write fails, also with `LAZY`. **Do not clear it with a Spark write:** Spark
finishes the rollback and deletes the rows of `<T>`, although that write reported success.

If you started the rollback of `<T>` yourself, in Spark, finish it there. Otherwise:

1. Stop all writers.
2. Read the whole table and look for the rows of `<T>`.
3. Look in `.hoodie/timeline` for a completed file named `<T>_<completion time>.<action>`. If it is
   there, delete `<R>.rollback.requested` and `<R>.rollback.inflight`. If it is not, keep them.
4. If the read in step 2 returned the rows, you are done.
5. If it failed with a missing file, or rows are missing, the rollback had already deleted files.
   [Rebuild the metadata table](#rebuild-the-metadata-table), then write the rows of `<T>` again.

### Rebuild the metadata table

The rebuild uses two Spark procedures, which take the name of a table in Spark's catalog. It drops the
record index, which hudi-rs creates by default and does not build again. Later upserts and deletes then
find the rows by scanning the stored keys, which takes longer on a large table.

1. Stop all writers.
2. Look in `.hoodie/timeline` for the two files of the refused write, and delete them if the rule
   [above](#after-a-write-conflict) allows it. If you rebuild while they are there, reads can miss the
   rows of the other, completed write.
3. Call Spark's `delete_metadata_table` procedure.
4. If the table is not partitioned, look for a `.hoodie_partition_metadata` file in its root folder.
   Any Spark write creates it. If it is missing, do one Spark insert with
   `hoodie.metadata.enable=false`. Without the file, reads return no rows after the next step.
5. Call Spark's `create_metadata_table` procedure.
6. Read the table with and without `hoodie.metadata.enable=false`. Both must return the same rows.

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
