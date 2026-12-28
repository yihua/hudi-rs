"""R1 and R3: repairs of the metadata table, run on tables created here."""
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


def say(*a): print("REPAIR", *a, flush=True)


def first(e):
    t = str(e).strip().split("\n")
    return (type(e).__name__ + ": " + " | ".join([t[0]] + [l.strip() for l in t[1:] if ("Exception" in l or "Caused by" in l) and not l.strip().startswith("at ")][:5]))[:900]


def sql(q):
    say("   sql>", q)
    return s.sql(q).collect()


OLD_CODE = """
import json, sys
import pyarrow as pa
from hudi import HudiTable
a = json.loads(sys.argv[1])
def t(rows): return pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]})
if a["create"]: HudiTable.create(a["path"], record_key="id", ordering_fields="ts", table_name=a["name"], **({"partition_by": "part"} if a["part"] else {}))
for rows in a["writes"]: getattr(HudiTable(a["path"], a["options"]), a["op"])(t(rows))
"""


def old(path, name, writes, create=False, part=True, op="upsert", options={}):
    r = subprocess.run([OLD, "-c", OLD_CODE, json.dumps(dict(path=path, name=name, writes=writes, create=create, part=part, op=op, options=options))], capture_output=True, text=True)
    if r.returncode: say("   0.7.0 FAILED", r.stderr.strip().split("\n")[-1][:300])


def table(rows): return pa.table({"id": [r[0] for r in rows], "ts": pa.array([r[1] for r in rows], pa.int64()), "city": [r[2] for r in rows], "part": [r[3] for r in rows]})


def partitions(path):
    for l in open(path + "/.hoodie/hoodie.properties"):
        if l.startswith("hoodie.table.metadata.partitions="): return l.strip().split("=", 1)[1]
    return "none"


def spark_rows(path, mdt):
    return sorted((r.id, r.ts, r.city) for r in s.read.format("hudi").option("hoodie.metadata.enable", mdt).load(path).select("id", "ts", "city").collect())


def rust_rows(path, options=None):
    b = HudiTable(path, options).read()
    return sorted((r["id"], r["ts"], r["city"]) for x in b for r in x.to_pylist())


def check(label, path):
    """Prints every check. Returns whether all of them passed."""
    say(" ", label)
    try:
        full = spark_rows(path, "false"); keys = sorted({r[0] for r in full})
        mdt, rust = spark_rows(path, "true"), rust_rows(path)
        rust_off = rust_rows(path, {"hoodie.metadata.enable": "false"})
        say(f"    rows: Spark without metadata table {len(full)} ({len(keys)} keys), Spark with it {len(mdt)}, hudi-rs {len(rust)}, hudi-rs without metadata table {len(rust_off)}, all equal {full == mdt == rust == rust_off}")
        have = partitions(path)
        say("    metadata partitions:", have)
        lost_rs = [k for k in keys if sum(b.num_rows for b in HudiTable(path).read(HudiReadOptions(filters=[("id", "=", k)]))) != sum(r[0] == k for r in full)]
        df = (s.read.format("hudi").option("hoodie.metadata.enable", "true").option("hoodie.metadata.record.index.enable", "true").option("hoodie.enable.data.skipping", "true").load(path))
        lost_sp = [k for k in keys if df.where(f"id = '{k}'").count() != sum(r[0] == k for r in full)]
        one = df.where(f"id = '{keys[0]}'")
        say(f"    key lookups that miss or differ: hudi-rs {len(lost_rs)} of {len(keys)} {lost_rs[:6]}, Spark {len(lost_sp)} of {len(keys)} {lost_sp[:6]}")
        say(f"    one lookup, {keys[0]}: hudi-rs {[r['ts'] for b in HudiTable(path).read(HudiReadOptions(filters=[('id', '=', keys[0])])) for r in b.to_pylist()]}, Spark {[r.ts for r in one.collect()]}")
        indexed = None
        if "record_index" in have:
            m = s.read.format("hudi").load(path + "/.hoodie/metadata").where("type = 5")
            indexed = {r.key for r in m.select("key").collect()}
            say(f"    keys in the record index: {len(indexed)}, missing {len(set(keys) - indexed)}, extra {len(indexed - set(keys))}")
        ok = full == mdt == rust == rust_off and not lost_rs and not lost_sp and indexed == set(keys) and len(full) == len(keys)
        say("    =>", "ALL PASS" if ok else "NOT OK")
        return ok
    except Exception as e:
        say("    check FAILED", first(e)); traceback.print_exc(); return False


def step(label, f):
    try:
        f(); say("  step ok:", label); return True
    except Exception as e:
        say("  step FAILED:", label, "|", first(e)); return False


INDEXES = {"hoodie.metadata.enable": "true", "hoodie.metadata.record.index.enable": "true", "hoodie.metadata.index.column.stats.enable": "true", "hoodie.metadata.index.partition.stats.enable": "true"}


def spark_write(name, values, conf):
    for k, v in conf.items(): sql(f"set {k}={v}")
    try: sql(f"insert into {name} (id, ts, city, part) values {values}")
    finally:
        for k in conf: s.conf.unset(k)


def rust_more(path, tag):
    def f():
        r = HudiTable(path).upsert(table([("k000", 900, "rs", "p0"), (f"new-{tag}", 1, "rs", "p1")]))
        say("    hudi-rs upsert of one stored and one new key: updates", r.num_updates, "inserts", r.num_inserts)
    return f


def key(i): return (f"k{i:03}", 1, f"c{i % 5}", f"p{i % 4}")


def timeline(path, label):
    d = path + "/.hoodie/metadata/.hoodie/timeline"
    done = sorted(f for f in os.listdir(d) if not f.endswith((".requested", ".inflight")) and os.path.isfile(d + "/" + f))
    h = d + "/history"
    say(f"    metadata timeline {label}: {len(done)} completed, first {done[:3]}, last {done[-3:]}, history files {len([f for f in os.listdir(h) if f.endswith('.parquet')]) if os.path.isdir(h) else 0}")


LOW = {"hoodie.keep.min.commits": "2", "hoodie.keep.max.commits": "3", "hoodie.clean.commits.retained": "1", "hoodie.metadata.compact.max.delta.commits": "1",
       "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.InProcessLockProvider", **INDEXES}


def damaged(name, by="hudi-rs", index=True):
    """A table whose record index loses keys in a 0.7.0 metadata compaction, as #1557 describes."""
    path = f"{OUT}/{name}"; say(f"  --- table created by {by}, {'with' if index else 'without'} CREATE INDEX and DROP INDEX")
    if by == "hudi-rs":
        old(path, name, [[key(i) for i in range(60)]], create=True, op="append")
        s.sql(f"create table {name} using hudi location '{path}'")
    for k, v in LOW.items(): s.sql(f"set {k}={v}")
    try:
        if by == "Spark":
            s.sql(f"create table {name} (id string, ts bigint, city string, part string) using hudi tblproperties (primaryKey='id', preCombineField='ts') partitioned by (part) location '{path}'")
            s.sql(f"insert into {name} (id, ts, city, part) values " + ", ".join(str(key(i)) for i in range(60)))
        for i in range(12): s.sql(f"update {name} set ts = {i + 2} where id = 'k00{i % 3}'").collect()
        timeline(path, "after 12 Spark updates")
        if index:
            step("create a secondary index", lambda: sql(f"create index idx_city on {name} (city)"))
            say("    metadata partitions:", partitions(path))
            step("drop it", lambda: sql(f"drop index idx_city on {name}"))
    finally:
        for k in LOW: s.conf.unset(k)
    say("    metadata partitions before the 0.7.0 write:", partitions(path)); timeline(path, "before the 0.7.0 write")
    check("before the 0.7.0 write", path)
    old(path, name, [[(f"n{i:03}", 1, "x", f"p{i % 4}") for i in range(60)]], options={"hoodie.metadata.compact.max.delta.commits": "1", "hoodie.keep.min.commits": "50", "hoodie.keep.max.commits": "60"})
    timeline(path, "after the 0.7.0 write"); s.sql(f"refresh table {name}")
    return path


def run(name, f):
    say("=====", name)
    try: f()
    except Exception as e: say("  RUN FAILED", first(e)); traceback.print_exc()


def r1():
    for base, by, index in (("rust", "hudi-rs", True), ("spark", "Spark", True), ("plain", "hudi-rs", False)):
        path = damaged(base, by, index); bad = not check("after the 0.7.0 write, before any repair", path)
        say("  DAMAGE", "DONE" if bad else "DID NOT HAPPEN", "| table created by", by, "| index step", index)
        if not bad: continue
        for stmt in ("insert", "update"):
            name = f"{base}_{stmt}"; p = f"{OUT}/{name}"; shutil.copytree(path, p); s.sql(f"create table {name} using hudi location '{p}'")
            say("  --- repair with one Spark", stmt)
            step("delete the metadata table", lambda: sql(f"call delete_metadata_table(table => '{name}')"))
            say("    metadata partitions now:", partitions(p) or "none", "| folder exists:", os.path.exists(p + "/.hoodie/metadata"))
            def write():
                if stmt == "insert": return spark_write(name, "('after', 1, 'sp', 'p0')", INDEXES)
                for k, v in INDEXES.items(): sql(f"set {k}={v}")
                try: sql(f"update {name} set city = 'sp' where id = 'k001'")
                finally:
                    for k in INDEXES: s.conf.unset(k)
            step("one Spark write with the indexes on", write)
            check("after the repair", p)
            step("one more hudi-rs upsert", rust_more(p, name)); check("after one more hudi-rs upsert", p)
        name = f"{base}_create"; p = f"{OUT}/{name}"; shutil.copytree(path, p); s.sql(f"create table {name} using hudi location '{p}'")
        say("  --- for comparison: delete_metadata_table, then create_metadata_table")
        step("delete the metadata table", lambda: sql(f"call delete_metadata_table(table => '{name}')"))
        step("create the metadata table", lambda: sql(f"call create_metadata_table(table => '{name}')"))
        check("after create_metadata_table", p)


def r3():
    for name, first_insert in (("r3", True), ("r3direct", False)):
        path = f"{OUT}/{name}"; say("  --- unpartitioned", "with the first insert" if first_insert else "control: delete the metadata table, then one Spark write")
        t = HudiTable.create(path, record_key="id", ordering_fields="ts", table_name=name)
        t.append(table([key(i) for i in range(40)]))
        say("    root partition metadata file:", os.path.exists(path + "/.hoodie_partition_metadata"))
        sql(f"create table {name} using hudi location '{path}'"); check("before", path)
        if first_insert:
            step("one Spark insert with the metadata table off", lambda: spark_write(name, "('first', 1, 'sp', 'p0')", {"hoodie.metadata.enable": "false"}))
            say("    root partition metadata file:", os.path.exists(path + "/.hoodie_partition_metadata"), "| metadata partitions:", partitions(path), "| folder exists:", os.path.exists(path + "/.hoodie/metadata"))
        else: step("delete the metadata table", lambda: sql(f"call delete_metadata_table(table => '{name}')"))
        step("one Spark write with the indexes on", lambda: spark_write(name, "('second', 1, 'sp', 'p0')", INDEXES))
        check("after the repair", path)
        step("one more hudi-rs upsert", rust_more(path, name)); check("after one more hudi-rs upsert", path)


say("hudi-rs", version("hudi"), "Spark", s.version, "| old hudi", subprocess.run([OLD, "-c", "from importlib.metadata import version; print(version('hudi'))"], capture_output=True, text=True).stdout.strip())
run("R1", r1); say("END")
