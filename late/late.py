"""A row that is older than a delete: who wrote what, and what each reader returns. a: insert, delete, late row. b stays."""
from common import *
import glob, pyarrow as pa
from hudi import HudiTable
def say(*a): print("LATE", *a, flush=True)
MARK = {"hoodie.payload.delete.field": "mark", "hoodie.payload.delete.marker": "true"}
SCHEMA = "id string, ts long, mark string, _hoodie_is_deleted boolean, p string"
PA = pa.schema([("id", pa.string()), ("ts", pa.int64()), ("mark", pa.string()), ("_hoodie_is_deleted", pa.bool_()), ("p", pa.string())])
n = 0
def rows(kind, deleted, *pairs): return [(i, t, "true" if deleted and kind == "marker" else "false", bool(deleted and kind == "flag"), "x") for i, t in pairs]
def by_spark(c, data, op="upsert", first=False, **extra):
    o = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.partitionpath.field": "p", "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.operation": op,
         "hoodie.datasource.write.table.type": "MERGE_ON_READ" if c["type"] == "mor" else "COPY_ON_WRITE", "hoodie.write.table.version": str(c["version"]), "hoodie.write.auto.upgrade": "false", "hoodie.compact.inline": "false",
         "hoodie.metadata.global.record.level.index.enable": "true" if c["index"] else "false", **(MARK if c["kind"] == "marker" else {}), **({"hoodie.index.type": "RECORD_INDEX"} if c["index"] else {}), **extra}
    spark.createDataFrame(data, SCHEMA).coalesce(1).write.format("hudi").options(**o).mode("overwrite" if first else "append").save(c["path"])
def by_rust(c, data, op="upsert"):
    t = HudiTable(c["path"], options=MARK if c["kind"] == "marker" else {}); d = pa.Table.from_pylist([dict(zip(PA.names, r)) for r in data], PA)
    if op == "delete": return t.delete_keys([r[0] for r in data])
    if op == "filter": return t.delete("id = 'a'")
    return getattr(t, op)(d)
def read(c):
    r = one(lambda: sorted((x["id"], x["ts"]) for b in HudiTable(c["path"], options=MARK if c["kind"] == "marker" else {}).read() for x in b.to_pylist()))
    s = one(lambda: sorted((x.id, x.ts) for x in spark.read.format("hudi").load(c["path"]).select("id", "ts").collect()))
    a = lambda v: v if isinstance(v, str) else "a=" + ",".join(str(t) for i, t in v if i == "a") if any(i == "a" for i, _ in v) else "a gone" if v else "no rows"
    return f"hudi-rs: {a(r)} / spark: {a(s)}"
def cell(first, then, type="mor", version=9, kind="marker", index=False, ts=(1, 10, 5), note="", extra=None, compact=False):
    global n; n += 1; c = dict(type=type, version=version, kind=kind, index=index, path=f"/tmp/late/{n}"); x = extra or {}
    def make():
        if first == "spark": by_spark(c, rows(kind, False, ("a", ts[0]), ("b", 1)), "upsert", True, **x)
        else:
            HudiTable.create(c["path"], record_key="id", partition_by="p", ordering_fields="ts", table_type=type, table_name="t", table_version=version, record_index_enabled=index, hudi_options=MARK if kind == "marker" else None); by_rust(c, rows(kind, False, ("a", ts[0]), ("b", 1)), "append")
    def write(t, deleted):
        op = "upsert" if kind in ("marker", "flag") or not deleted else "filter" if kind == "filter" else "delete"
        (by_spark if then == "spark" else by_rust)(c, rows(kind, deleted, ("a", t)), op, **(x if then == "spark" else {}))
    out = []
    for step in [make, lambda: write(ts[1], True), lambda: HudiTable(c["path"]).compact() if compact else None, lambda: write(ts[2], False)]:
        r = one(lambda: (step(), None)[1]); out.append((r + " " if r else "") + read(c))
    files = [f for f in glob.glob(c["path"] + "/p=x/*") + glob.glob(c["path"] + "/x/*")]; logs = len([f for f in glob.glob(c["path"] + "/*/.*.log.*") if not f.endswith(".crc")])
    say(f"| {type} v{version} | {kind} | index {'on' if index else 'off'} | created by {first}, then {then} | ts {ts} {note}{' compacted after delete' if compact else ''} | after insert: {out[0]} | after delete: {out[1]} | AFTER LATE ROW: {out[3]} | base files {len([f for f in files if f.endswith('.parquet')])} logs {logs}")
    if n in (1, 2, 3): say("properties", sorted(l.strip() for l in open(c["path"] + "/.hoodie/hoodie.properties") if any(k in l for k in ("merge", "payload", "ordering", "precombine", "partitions=", "version"))))
for first, then in [("spark", "spark"), ("rust", "rust"), ("rust", "spark"), ("spark", "rust")]:
    for type in ["mor", "cow"]:
        for version in [9, 8]:
            for kind in ["marker", "flag", "delete"]: cell(first, then, type, version, kind)
for who in ["spark", "rust"]:
    for type in ["mor", "cow"]:
        for kind in ["marker", "flag", "delete"]: cell(who, who, type, 9, kind, index=True)
for kind in ["marker", "flag", "delete"]:
    for type in ["mor", "cow"]: cell("spark", "spark", type, 6, kind)
cell("spark", "rust", "mor", 6, "flag"); cell("rust", "rust", "mor", 9, "filter"); cell("rust", "rust", "cow", 9, "filter")
# The other list's case: a delete marker with ordering value 0, then a row older than the stored one.
for who in ["spark", "rust"]:
    for index in [False, True]: cell(who, who, "mor", 9, "marker", index, (5, 0, 3), "delete marker with ordering value 0")
# The key's first row is in a log file: Spark's in-memory and bucket indexes write inserts to logs.
for then in ["spark", "rust"]:
    for kind in ["marker", "flag"]:
        cell("spark", then, "mor", 9, kind, note="bucket index", extra={"hoodie.index.type": "BUCKET", "hoodie.bucket.index.num.buckets": "2"})
def in_memory(then, kind):
    keep = by_spark.__globals__["by_spark"]
    def first_only(c, data, op="upsert", first=False, **extra): return keep(c, data, op, first, **({"hoodie.index.type": "INMEMORY"} if first else {}))
    globals()["by_spark"] = first_only
    try: cell("spark", then, "mor", 9, kind, note="first row in a log file, later writes with the default index")
    finally: globals()["by_spark"] = keep
for then in ["spark", "rust"]:
    for kind in ["marker", "flag"]: in_memory(then, kind)
for first, then in [("rust", "rust"), ("spark", "spark"), ("rust", "spark")]: cell(first, then, "mor", 9, "marker", compact=True)
say("END", n)
