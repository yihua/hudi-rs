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


"""Run every step of two guide sections as written, with Spark where they name it.

The sections are "A pending rollback of a completed write" with "Rebuild the
metadata table" in docs/python/concurrency.md, and "Failed writes" in
docs/python/maintenance.md. The states come from processes that are killed.
"""

import glob
import os
import shutil
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import check as c
from hudi import HudiTable
from pyspark.sql import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
ONE = [("m", "sf", 0)]
HUDI = "org.apache.spark.sql.hudi"


def session():
    s = (
        SparkSession.builder.master("local[4]")
        .appName("guide")
        .config("spark.jars", os.environ["HUDI_BUNDLE"])
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", f"{HUDI}.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", f"{HUDI}.catalog.HoodieCatalog")
        .config("spark.sql.warehouse.dir", os.path.join(c.WORK, "warehouse"))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    return s


SPARK = None
NAMES = {}
LOCK = threading.Lock()


def name_of(uri):
    """The table under a name in Spark's catalog, as the procedures need it."""
    with LOCK:
        if uri not in NAMES:
            NAMES[uri] = f"t{len(NAMES)}"
            SPARK.sql(f"CREATE TABLE {NAMES[uri]} USING hudi LOCATION '{c.path_of(uri)}'")
    return NAMES[uri]


def call(case, sql):
    ok, out = c.attempt(lambda: [tuple(r) for r in SPARK.sql(sql).collect()])
    case.verdict(ok, f"{sql} -> {str(out)[:300]}")
    return ok


def spark_insert(uri, rows, **options):
    with open(os.path.join(c.path_of(uri), ".hoodie/hoodie.properties")) as f:
        lines = [x.strip().split("=", 1) for x in f if "=" in x and x[0] != "#"]
    props = dict(lines)
    df = SPARK.createDataFrame(rows, "id string, city string, value long")
    w = (
        df.write.format("hudi")
        .option("hoodie.table.name", props["hoodie.table.name"])
        .option("hoodie.datasource.write.operation", "insert")
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option(
            "hoodie.datasource.write.partitionpath.field",
            props.get("hoodie.table.partition.fields", ""),
        )
        .option("hoodie.datasource.write.hive_style_partitioning", "true")
    )
    for key, value in options.items():
        w = w.option(key.replace("__", "."), value)
    w.mode("append").save(c.path_of(uri))


def spark_read(uri, mdt):
    def rows():
        df = SPARK.read.format("hudi").option("hoodie.metadata.enable", mdt)
        got = df.load(c.path_of(uri)).select("id", "city", "value").collect()
        return sorted(tuple(r) for r in got)

    ok, out = c.attempt(rows)
    return out if ok else "FAILS " + out


def check_all(case, uri, expected, label):
    """hudi-rs and Spark, each with and without the metadata table."""
    ok = c.check_rows(case, uri, expected, label)
    for mdt in ("true", "false"):
        got = spark_read(uri, mdt)
        good = got == sorted(expected)
        if not good:
            case.verdict(False, f"{label}: Spark, metadata {mdt}: {c.brief(got)}")
        ok = ok and good
    return ok


def apply(rows, what):
    """The rows after one write; `what` is an operation of T or a staged one."""
    if what == "staged insert":
        return sorted(rows + c.OPS["append"])
    if what == "staged upsert":
        return c.upserted(rows, c.OPS["upsert"])
    return c.after(rows, what)


def staged(uri, kind):
    table = HudiTable(uri)
    operation, paths, files, _ = c.STAGED[kind]
    instant = table.start_commit(operation, partition_paths=paths)
    statuses = [
        c.stage(table, instant, k, city, rows, f"later-{i}")
        for i, (k, city, rows) in enumerate(files)
    ]
    return table.commit(instant, statuses, c.SCHEMA).requested_time


def staged_or_undone(uri, kind):
    """A staged write that fails is rolled back, so that it blocks nothing."""
    before = set(c.pending(uri))
    try:
        return staged(uri, kind)
    except Exception:
        for instant in set(c.pending(uri)) - before:
            HudiTable(uri).rollback(instant)
        raise


def full_error(f):
    """The whole text of an error, with the causes of a Spark error."""
    try:
        f()
    except Exception as e:
        return str(e)
    return None


def files_of(uri):
    """Every file of the table but the ones a failed Spark write may add."""
    root = c.path_of(uri)
    return {
        os.path.relpath(os.path.join(d, f), root)
        for d, _, names in os.walk(root)
        for f in names
        if ".crc" not in f
    }


def repeat(uri, what):
    """Guide step 3 for one write: how the guide says to run it again."""
    table = HudiTable(uri)
    if what in ("append", "staged insert"):
        return table.upsert(c.tab(c.OPS["append"]))
    if what == "append_dup":
        there = c.read(uri)
        missing = [r for r in c.OPS[what] if r not in there]
        return table.append(c.tab(missing)) if missing else "no row is missing"
    if what == "staged upsert":
        return table.upsert(c.tab(c.OPS["upsert"]))
    return c.run_op(table, what)


def rebuild(case, uri, partitioned):
    """"Rebuild the metadata table", steps 2 to 5. Returns the rows it added."""
    added = []
    name = name_of(uri)
    if not call(case, f"CALL delete_metadata_table(table => '{name}')"):
        return None
    if not partitioned:
        marker = glob.glob(c.path_of(uri) + "/.hoodie_partition_metadata*")
        case.say(f"root partition metadata file before the rebuild: {bool(marker)}")
        if not marker:
            ok, out = c.attempt(
                lambda: spark_insert(uri, ONE, hoodie__metadata__enable="false")
            )
            case.verdict(ok, f"one Spark insert: {'DONE' if ok else out}")
            if not ok:
                return None
            added = ONE
            marker = glob.glob(c.path_of(uri) + "/.hoodie_partition_metadata*")
            case.verdict(bool(marker), "the insert stored the partition metadata file")
    if not call(case, f"CALL create_metadata_table(table => '{name}')"):
        return None
    folder = os.path.join(c.path_of(uri), ".hoodie/metadata")
    parts = sorted(x for x in os.listdir(folder) if x[0] != ".")
    case.verdict(bool(parts), f"metadata partitions after the rebuild: {parts}")
    case.say(f"record index dropped: {'record_index' not in parts}")
    both = c.read(uri), c.read(uri, mdt=False)
    case.verdict(both[0] == both[1], f"rebuild step 5, both reads: {c.brief(both[0])}")
    return added


def guide(table_type, mdt, partition_by, op, stage, later=()):
    kind = f"{table_type} mdt={'yes' if mdt else 'no'}"
    kind += "" if partition_by else " not-partitioned"

    def body(case):
        uri = c.create(table_type, mdt, partition_by=partition_by)
        instant = c.reach_a(case, uri, op, stage, "settings")
        if not instant:
            return
        done = []
        for what in later:
            ok, out = c.attempt(lambda w=what: staged_or_undone(uri, w.split()[1]))
            case.say(f"{what} while the rollback is pending: {out}"[:200])
            if ok:
                done.append(what)
        message = full_error(lambda: HudiTable(uri).append(c.tab(c.NEXT)))
        if message is None:
            case.verdict(False, "STATE NOT REACHED: the append is not refused")
            return
        named = '"A pending rollback of a completed write"' in message
        case.verdict(named and "can finish the rollback" in message, f"error: {message}")
        case.say(f"read before the steps: {c.brief(c.read(uri))}")

        expected = c.after(c.BASE, op)
        for what in done:
            expected = apply(expected, what)
        rollback = c.rollback_files(uri)[0].split(".")[0]
        if f"{rollback}.rollback.inflight" not in c.timeline(uri):
            c.rm(uri, f"{rollback}.rollback.requested")
            ok, out = c.attempt(lambda: HudiTable(uri).append(c.tab(c.NEXT)))
            case.verdict(ok, f"not there: the failed write: {'DONE' if ok else out}")
            expected = sorted(expected + c.NEXT)
            check_all(case, uri, expected, "not there: rows")
        else:
            c.rm(uri, f"{rollback}.rollback.requested")
            c.rm(uri, f"{rollback}.rollback.inflight")
            added = rebuild(case, uri, bool(partition_by)) if mdt else []
            if added is None:
                return
            for what in [op, *done]:
                ok, out = c.attempt(lambda w=what: repeat(uri, w))
                case.verdict(ok, f"run again {what}: {str(out)[:160]}")
            if added:
                ok, out = c.attempt(lambda: HudiTable(uri).upsert(c.tab(added)))
                case.verdict(ok, f"run again the Spark insert: {str(out)[:160]}")
            expected = sorted(expected + added)
            check_all(case, uri, expected, "there: rows after all steps")
        # Known and separate: on a table without partitions and without a metadata
        # table, a Spark write that creates one hides the rows of hudi-rs.
        options = {} if mdt or partition_by else {"hoodie__metadata__enable": "false"}
        ok, out = c.attempt(lambda: spark_insert(uri, [("s", "la", 8)], **options))
        case.verdict(ok, f"a Spark insert after it: {'DONE' if ok else out}")
        expected = sorted(expected + [("s", "la", 8)])
        check_all(case, uri, expected, "after a Spark insert")
        if ("n", "sf", 99) not in expected:
            c.later_writes(case, uri, expected, "hudi-rs writes after it")

    text = f"GUIDE {kind} {op} {stage}" + (f" then {', '.join(later)}" if later else "")
    c.guarded(text, body)


def warning(table_type, mdt, op, stage, later=False):
    """What the error warns of: a Spark write while the rollback is pending."""

    def body(case):
        uri = c.create(table_type, mdt)
        instant = c.reach_a(case, uri, op, stage, "settings")
        if not instant:
            return
        if later:
            ok, out = c.attempt(lambda: staged_or_undone(uri, "insert"))
            case.verdict(ok, f"staged insert after T: {out}"[:200])
            if not ok:
                return
        before, rows = files_of(uri), c.read(uri, mdt=False)
        error = full_error(lambda: spark_insert(uri, [("s", "la", 8)]))
        lost = sorted(before - files_of(uri))
        case.say(f"rows before {c.brief(rows)}; after {c.brief(c.read(uri, mdt=False))}")
        gone = not c.data_files(uri, instant)
        if later:
            why = [x for x in (error or "").splitlines() if "Caused by" in x]
            case.verdict(error is not None, f"the Spark insert fails: {why[-1:]}")
            case.verdict(not lost, f"files deleted by it: {lost}")
            case.verdict(rows == c.read(uri, mdt=False), "the rows are unchanged")
        else:
            case.verdict(error is None, f"the Spark insert: {(error or 'DONE')[:300]}")
            case.verdict(gone, f"the files of T are deleted: {len(lost)} files gone")

    more = " with a later commit" if later else ""
    c.guarded(
        f"WARNING {table_type} mdt={'yes' if mdt else 'no'} {op} {stage}{more}", body
    )


SPARK_STOPS = {
    "before-its-inflight-file": c.hook("O", c.TIMELINE + r"[0-9]+\.rollback\.inflight$", "k"),
}


def finish_in_spark(table_type, mdt, stop, finish):
    """A rollback of T that the user started in Spark, stopped, and finishes there."""

    def body(case):
        uri = c.create(table_type, mdt)
        instant = HudiTable(uri).append(c.tab(c.OPS["append"])).requested_time
        env = dict(os.environ, **SPARK_STOPS[stop], HK_DIR=c.WORK, SHIM=c.SO)
        p = subprocess.run(
            [sys.executable, os.path.join(HERE, "guide.py"), "rollback", uri, instant],
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )
        out = [x for x in p.stdout.splitlines() if x.startswith("OUT")]
        case.say(f"Spark rollback process: exit {p.returncode} {out}"[:300])
        files = [x for x in c.timeline(uri) if instant in x or ".rollback" in x]
        case.say(f"timeline: {files}")
        if not c.rollback_files(uri) or any(
            x.endswith(".rollback") for x in c.timeline(uri)
        ):
            case.say("STATE NOT REACHED")
            return
        ok, message = c.attempt(lambda: HudiTable(uri).append(c.tab(c.NEXT)))
        case.say(f"hudi-rs append in this state: {'DONE' if ok else message[:330]}")
        if ok:
            case.say(f"rows: {c.brief(c.read(uri))}")
            return
        if finish == "with a later commit":
            ok, out = c.attempt(lambda: staged_or_undone(uri, "upsert"))
            case.verdict(ok, f"staged upsert after T: {out}"[:200])
            before, rows = files_of(uri), c.read(uri, mdt=False)
            args = f"table => '{name_of(uri)}', instant_time => '{instant}'"
            error = full_error(
                lambda: SPARK.sql(f"CALL rollback_to_instant({args})").collect()
            )
            why = [x for x in (error or "").splitlines() if "Caused by" in x]
            case.verdict(error is not None, f"rollback_to_instant fails: {why[-1:]}")
            lost = sorted(before - files_of(uri))
            case.verdict(not lost, f"files deleted by it: {lost}")
            case.verdict(rows == c.read(uri, mdt=False), "the rows are unchanged")
            return
        if finish == "rollback_to_instant":
            args = f"table => '{name_of(uri)}', instant_time => '{instant}'"
            call(case, f"CALL rollback_to_instant({args})")
            expected = c.BASE
        else:
            ok, out = c.attempt(lambda: spark_insert(uri, [("s", "la", 8)]))
            case.verdict(ok, f"the Spark insert: {'DONE' if ok else out}")
            expected = c.BASE + [("s", "la", 8)]
        case.say(f"rollback files: {c.rollback_files(uri)}")
        check_all(case, uri, expected, "T is gone, the other rows are there")
        ok, out = c.attempt(lambda: HudiTable(uri).append(c.tab(c.NEXT)))
        case.verdict(ok, f"hudi-rs append after it: {'DONE' if ok else out}")
        check_all(case, uri, expected + c.NEXT, "rows after it")

    label = f"FINISH {table_type} mdt={'yes' if mdt else 'no'} {stop} {finish}"
    c.guarded(label, body)


def spark_rollback(uri, instant):
    """Runs in its own process, whose JVM the shim stops."""
    global SPARK
    os.environ["LD_PRELOAD"] = os.environ["SHIM"]
    SPARK = session()
    args = f"table => '{name_of(uri)}', instant_time => '{instant}'"
    print("OUT", SPARK.sql(f"CALL rollback_to_instant({args})").collect(), flush=True)


def main():
    global SPARK
    with open(os.path.join(c.WORK, "shim.c"), "w") as f:
        f.write(c.SHIM)
    subprocess.run(
        ["gcc", "-shared", "-fPIC", "-O1", "-o", c.SO, f.name, "-ldl", "-lpthread"],
        check=True,
    )
    print("######## Failed writes: single calls and staged writes")
    ops = ["append", "upsert", "update", "delete", "delete_keys", "delete_records"]
    jobs = [
        (c.case_b, t, m, op, kill)
        for t, m in (("cow", True), ("mor", True), ("cow", False))
        for op in [*ops, "overwrite", "dpo"]
        for kill in ("first-data-file", "at-commit")
    ]
    jobs += [
        (c.case_staged, t, f"mdt={m}", {"mdt": m}, op, kill)
        for t in ("cow", "mor")
        for m in (True, False)
        for op in c.STAGED
        for kill in ("after-staging", "at-commit")
    ]
    jobs += [(c.case_two_staged, m) for m in (True, False)]
    jobs += [(c.some_statuses, m) for m in (True, False)]
    with ThreadPoolExecutor(6) as pool:
        for future in [pool.submit(*job) for job in jobs]:
            future.result()

    print("\n######## A pending rollback of a completed write")
    SPARK = session()
    print("spark", SPARK.version, "bundle", os.path.basename(os.environ["HUDI_BUNDLE"]))
    zero, some, mdt_log = "0-before-inflight", "2-some-deleted", "4-one-mdt-log-gone"
    jobs = []
    for t in ("cow", "mor"):
        for m in (True, False):
            for stage in (zero, some, "5-before-complete"):
                jobs.append((warning, t, m, "append", stage))
            if (t, m) != ("mor", True):  # staged commits need no record index
                for stage in (zero, some):
                    jobs.append((warning, t, m, "upsert", stage, True))
    for t in ("cow", "mor"):
        for m in (True, False):
            for op in ("append", "delete"):
                jobs.append((guide, t, m, "city", op, zero))
            stages = [some, mdt_log, "5-before-complete"] if m else [some]
            for stage in stages:
                for op in ("append", "append_dup", *ops[1:4], "overwrite", "dpo"):
                    jobs.append((guide, t, m, "city", op, stage))
            for op in ("append", "upsert", "delete", "overwrite"):
                jobs.append((guide, t, m, None, op, zero))
                jobs.append((guide, t, m, None, op, "5-before-complete"))
            for op in ("upsert", "delete", "overwrite"):
                jobs.append((guide, t, m, "city", op, some, ("staged insert",)))
            both = ("staged insert", "staged upsert")
            jobs.append((guide, t, m, "city", "upsert", some, both))
    for t in ("cow", "mor"):
        for m in (True, False):
            for stop in SPARK_STOPS:
                finishes = ["rollback_to_instant", "insert"]
                if stop != "at-the-first-data-file" and (t, m) != ("mor", True):
                    finishes.append("with a later commit")
                for finish in finishes:
                    jobs.append((finish_in_spark, t, m, stop, finish))
    print(f"{len(jobs)} cases")
    with ThreadPoolExecutor(4) as pool:
        for future in [pool.submit(*job) for job in jobs]:
            future.result()
    SPARK.stop()
    print(f"\n#### {len(c.BAD)} lines marked BAD")
    for line in c.BAD:
        print("-", line)
    shutil.rmtree(c.WORK, ignore_errors=True)


if __name__ == "__main__":
    if len(sys.argv) > 3 and sys.argv[1] == "rollback":
        spark_rollback(sys.argv[2], sys.argv[3])
    else:
        main()
