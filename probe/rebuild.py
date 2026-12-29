"""Spark rebuilds of the metadata table of unpartitioned tables that hudi-rs wrote."""
import json, os, shutil, subprocess, sys, traceback
from importlib.metadata import version
import pyarrow as pa
from hudi import HudiReadOptions, HudiTable
from pyspark.sql import SparkSession

OUT, OLD = sys.argv[1], sys.argv[2]  # folder for tables, python with hudi 0.7.0
s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
     .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
     .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
     .config("spark.sql.warehouse.dir", OUT + "/warehouse").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
s.sparkContext.setLogLevel("ERROR")
INDEXES = {"hoodie.metadata.enable": "true", "hoodie.metadata.record.index.enable": "true", "hoodie.metadata.index.column.stats.enable": "true", "hoodie.metadata.index.partition.stats.enable": "true"}
FILE = ".hoodie_partition_metadata"
results = []


def say(*a): print("ROOT", *a, flush=True)


OLD_CODE = """
import json, sys
import pyarrow as pa
from hudi import HudiTable
a = json.loads(sys.argv[1])
def t(rows): return pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]})
HudiTable.create(a["path"], record_key="id", ordering_fields="ts", table_name=a["name"], table_type=a["type"], metadata_table_enabled=a["mdt"], **({"partition_by": "part"} if a["part"] else {}))
HudiTable(a["path"]).append(t(a["first"]))
HudiTable(a["path"]).upsert(t(a["second"]))
"""
FIRST = [(f"k{i:03}", 1, f"c{i % 5}", f"p{i % 4}") for i in range(40)]
SECOND = [("k001", 2, "up", "p1"), ("k002", 2, "up", "p2")]


def table(rows): return pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]})


def create(python, path, name, kind, mdt, part=False):
    r = subprocess.run([python, "-c", OLD_CODE, json.dumps(dict(path=path, name=name, type=kind, mdt=mdt, part=part, first=FIRST, second=SECOND))], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-800:]


def root(path):
    f = f"{path}/{FILE}"
    return open(f).read() if os.path.exists(f) else None


def spark_rows(path, mdt): return sorted((r.id, r.ts, r.city) for r in s.read.format("hudi").option("hoodie.metadata.enable", mdt).load(path).select("id", "ts", "city").collect())


def rust_rows(path, options=None): return sorted((r["id"], r["ts"], r["city"]) for b in HudiTable(path, options).read() for r in b.to_pylist())


def check(path, want):
    """The list of what is wrong; empty when all reads and key lookups agree with `want`."""
    want, bad = sorted(want), []
    for label, got in (("Spark without metadata table", spark_rows(path, "false")), ("Spark with it", spark_rows(path, "true")),
                       ("hudi-rs", rust_rows(path)), ("hudi-rs without metadata table", rust_rows(path, {"hoodie.metadata.enable": "false"}))):
        if got != want: bad.append(f"{label}: {len(got)} of {len(want)} rows")
    keys = [r[0] for r in want]
    lost = [k for k in keys if sum(b.num_rows for b in HudiTable(path).read(HudiReadOptions(filters=[("id", "=", k)]))) != 1]
    if lost: bad.append(f"hudi-rs key lookups: {len(lost)} of {len(keys)} wrong")
    df = s.read.format("hudi").option("hoodie.metadata.enable", "true").option("hoodie.metadata.record.index.enable", "true").option("hoodie.enable.data.skipping", "true").load(path)
    lost = [k for k in keys if df.where(f"id = '{k}'").count() != 1]
    if lost: bad.append(f"Spark key lookups: {len(lost)} of {len(keys)} wrong")
    return bad


def check_index(path, want):
    m = s.read.format("hudi").load(path + "/.hoodie/metadata").where("type = 5")
    indexed, keys = {r.key for r in m.select("key").collect()}, {r[0] for r in want}
    return [] if indexed == keys else [f"record index: {len(keys - indexed)} keys missing, {len(indexed - keys)} extra"]


def write(path, verb, rows):
    t, rows = HudiTable(path), dict((r[0], r) for r in rows)
    if verb == "append": new = [("new", 1, "rs", "p0")]; t.append(table(new))
    elif verb == "upsert": new = [("k000", 9, "rs", "p0"), ("new", 1, "rs", "p0")]; t.upsert(table(new))
    elif verb == "delete": new = []; assert t.delete_keys(["k003"]).num_deletes == 1; del rows["k003"]
    elif verb == "compact": new = []; assert t.compact().requested_time
    rows.update((r[0], r) for r in new)
    return list(rows.values())


def rebuild(name, path, rows, mdt):
    """Spark deletes the metadata table if there is one, then builds it in one insert."""
    s.sql(f"create table {name} using hudi location '{path}'")
    if mdt:
        s.sql(f"call delete_metadata_table(table => '{name}')").collect()
        assert not os.path.exists(path + "/.hoodie/metadata")
    for k, v in INDEXES.items(): s.sql(f"set {k}={v}")
    try: s.sql(f"insert into {name} (id, ts, city, part) values ('spark', 1, 'sp', 'p0')")
    finally:
        for k in INDEXES: s.conf.unset(k)
    assert os.path.exists(path + "/.hoodie/metadata")
    return rows + [("spark", 1, "sp", "p0")]


def run(name, source, kind, mdt, verb, expect_ok, part=False, folders=()):
    """One case. `verb` is the write by the new code between the older table and the rebuild, or None."""
    path = f"{OUT}/{name}"
    try:
        if os.path.isdir(source): shutil.copytree(source, path)
        else: create(source, path, name, kind, mdt, part)
        rows = [r for r in FIRST if r[0] not in ("k001", "k002")] + SECOND
        for f in folders: os.makedirs(f"{path}/{f}"); open(f"{path}/{f}/0.json", "w").write("{}")
        before = root(path)
        if verb: rows = write(path, verb, rows)
        after = root(path)
        flat = lambda rs: [r[:3] for r in rs]
        bad = [f"before the rebuild: {b}" for b in check(path, flat(rows))]
        rows = rebuild(name, path, rows, mdt)
        rebuilt = check(path, flat(rows)) + check_index(path, flat(rows))
        bad += [f"after the rebuild: {b}" for b in rebuilt]
        if not rebuilt:
            HudiTable(path).upsert(table([("k004", 7, "rs", "p0"), ("last", 1, "rs", "p0")]))
            rows = [r for r in rows if r[0] != "k004"] + [("k004", 7, "rs", "p0"), ("last", 1, "rs", "p0")]
            bad += [f"after one more hudi-rs upsert: {b}" for b in check(path, flat(rows)) + check_index(path, flat(rows))]
        ok = not bad
        say(f"{name}: root file before {before is not None}, after the new write {after is not None}; {'ALL PASS' if ok else 'ROWS HIDDEN OR WRONG'}")
        for b in bad: say("    ", b)
        if part and (before or after): bad.append("root file on a partitioned table"); ok = False
        results.append((name, "AS EXPECTED" if ok == expect_ok else "UNEXPECTED"))
    except Exception as e:
        say(f"{name}: ERROR {type(e).__name__}: {str(e)[:600]}"); traceback.print_exc(); results.append((name, "UNEXPECTED (error)"))
    return path


say("hudi-rs under test", version("hudi"), "| Spark", s.version, "| older hudi-rs", subprocess.run([OLD, "-c", "from importlib.metadata import version; print(version('hudi'))"], capture_output=True, text=True).stdout.strip())
s.sql(f"create table by_spark (id string, ts bigint, city string, part string) using hudi tblproperties (primaryKey='id', preCombineField='ts') location '{OUT}/by_spark'")
say("Spark table after CREATE TABLE: root file", root(f"{OUT}/by_spark") is not None)
s.sql("insert into by_spark values ('a', 1, 'x', 'p')"); say("after its first insert:", repr(root(f"{OUT}/by_spark")))
say("===== tables written by 0.7.0")
for kind in ("cow", "mor"):
    for mdt in (True, False):
        base = f"{kind}_{'mdt' if mdt else 'nomdt'}"; src = f"{OUT}/src_{base}"; create(OLD, src, base, kind, mdt)
        run(f"{base}_untouched", src, kind, mdt, None, False)
        for verb in ("append", "upsert", "delete") + (("compact",) if kind == "mor" else ()): run(f"{base}_{verb}", src, kind, mdt, verb, True)
        if mdt: run(f"{base}_append_beside_other_folders", src, kind, mdt, "append", True, folders=("_temporary/0", "checkpoint/offsets", "metadata", "_delta_log"))
say("===== tables written only by the code under test")
for kind in ("cow", "mor"):
    for mdt in (True, False): path = run(f"new_{kind}_{'mdt' if mdt else 'nomdt'}", sys.executable, kind, mdt, None, True)
say("hudi-rs file:", repr(root(path)))
say("===== partitioned tables written by 0.7.0")
for kind in ("cow", "mor"):
    for mdt in (True, False): run(f"part_{kind}_{'mdt' if mdt else 'nomdt'}", OLD, kind, mdt, "append", True, part=True)
say("===== summary")
for n, r in results: say(f"{r:20} {n}")
say("END", len(results), "cases,", sum(r != "AS EXPECTED" for _, r in results), "unexpected")
