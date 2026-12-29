"""One file per row: float filters in hudi-rs main, the PR and Spark, on the same tables."""
import json, os, shutil, subprocess, sys, traceback
import numpy as np
out, stage = sys.argv[1], sys.argv[2]
NAN, NEGNAN = 0x7ff8000000000000, 0xfff8000000000000
ROWS = [("minus1", -1.0), ("negzero", -0.0), ("zero", 0.0), ("tenth", 0.1), ("one", 1.0), ("inf", float("inf")), ("neginf", float("-inf")), ("nan", NAN), ("negnan", NEGNAN), ("null", None)]
VALUES = ["0", "-0.0", "1", "0.1", "Infinity", "-Infinity", "NaN"]
FILTERS = [(c, op, v) for c in ("d", "f") for op in ("<", "<=", "=", "!=", ">=", ">") for v in VALUES] + [(c, op, v) for c in ("d", "f") for op in ("IN", "NOT IN") for v in ("0,1", "-0.0,1", "NaN,1", "0,1,2,3")]
TABLES = ["rs_cow", "rs_mor", "sp_cow", "sp_mor", "rs_one"]


def rs_write():
    import pyarrow as pa
    from hudi import HudiTable
    def batch(rows):
        d = np.array([v if isinstance(v, int) else np.float64(0.0 if v is None else v).view(np.uint64) for _, v in rows], dtype=np.uint64).view(np.float64)
        f = d.astype(np.float32); mask = np.array([v is None for _, v in rows])
        for i, (_, v) in enumerate(rows):
            if v == NEGNAN and isinstance(v, int): f[i:i + 1] = np.array([0xffc00000], dtype=np.uint32).view(np.float32)
        return pa.table({"id": [k for k, _ in rows], "ts": pa.array([1] * len(rows), pa.int64()), "d": pa.array(d, mask=mask), "f": pa.array(f, mask=mask), "part": ["p"] * len(rows)})
    for n, kind in (("rs_cow", "cow"), ("rs_mor", "mor"), ("rs_one", "cow")):
        t = HudiTable.create(f"{out}/{n}", record_key="id", partition_by="part", ordering_fields="ts", table_type=kind, table_name=n)
        if n == "rs_one": t.append(batch(ROWS))
        else:
            for r in ROWS: t.append(batch([r]))


def rs_read(who):
    from hudi import HudiReadOptions, HudiTable
    res = {}
    for n in TABLES:
        for c, op, v in FILTERS:
            try: res[f"{n}|{c} {op} {v}"] = sorted(r["id"] for b in HudiTable(f"{out}/{n}").read(HudiReadOptions(filters=[(c, op, v)])) for r in b.to_pylist())
            except Exception as e: res[f"{n}|{c} {op} {v}"] = ["ERROR " + str(e)[:120]]
        for w in ("d < 0", "d = 0", "d >= 0", "f < 0"):
            p = f"{out}/del_{who}"; shutil.rmtree(p, ignore_errors=True); shutil.copytree(f"{out}/{n}", p)
            try:
                HudiTable(p).delete(w); left = {r["id"] for b in HudiTable(p).read() for r in b.to_pylist()}
                res[f"{n}|DELETE {w}"] = sorted({k for k, _ in ROWS} - left)
            except Exception as e: res[f"{n}|DELETE {w}"] = ["ERROR " + str(e)[:120]]
    json.dump(res, open(f"{out}/{who}.json", "w"))


def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
         .config("spark.sql.warehouse.dir", out + "/wh").config("spark.sql.catalogImplementation", "in-memory").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    if stage == "spark-write":
        for n, kind in (("sp_cow", "cow"), ("sp_mor", "mor")):
            s.sql(f"create table {n} (id string, ts bigint, d double, f float, part string) using hudi tblproperties (primaryKey='id', preCombineField='ts', type='{kind}') partitioned by (part) location '{out}/{n}'")
            s.sql("set hoodie.metadata.index.column.stats.enable=true")
            for k, v in ROWS:
                if k == "negnan": continue  # Spark SQL has no literal for it
                x = "null" if v is None else "'NaN'" if k == "nan" else f"'{v}'"
                s.sql(f"insert into {n} (id, ts, d, f, part) values ('{k}', 1, cast({x} as double), cast({x} as float), 'p')")
        return
    res = {}
    lit = lambda c, v: f"cast('{v}' as {'double' if c == 'd' else 'float'})"
    modes = {"none": (0, 0, 0), "pushdown only": (1, 0, 0), "skipping only": (0, 1, 1), "skipping without partition stats": (0, 1, 0), "all three (default)": (1, 1, 1)}
    for n in TABLES:
        for mode, (push, skip, part) in modes.items():
            b = lambda x: str(bool(x)).lower()
            s.conf.set("spark.sql.parquet.filterPushdown", b(push))
            df = (s.read.format("hudi").option("hoodie.metadata.enable", b(skip)).option("hoodie.enable.data.skipping", b(skip)).option("hoodie.metadata.index.column.stats.enable", b(skip))
                  .option("hoodie.metadata.index.partition.stats.enable", b(part)).load(f"{out}/{n}"))
            for c, op, v in FILTERS:
                w = f"{c} {op} ({', '.join(lit(c, x) for x in v.split(','))})" if "IN" in op else f"{c} {op} {lit(c, v)}"
                res[f"{mode}|{n}|{c} {op} {v}"] = sorted(r.id for r in df.where(w).select("id").collect())
        for mode in modes:
            bad = [f"{c} {op} {v}" for c, op, v in FILTERS if c == "d" and res[f"{mode}|{n}|{c} {op} {v}"] != res[f"none|{n}|{c} {op} {v}"]]
            print(f"PNZ2 {n} | {mode} | {len(bad)} of {len(FILTERS) // 2} double filters differ | {bad}")
    print("PNZ2 PARTS", [l.strip() for l in open(f"{out}/sp_cow/.hoodie/hoodie.properties") if "metadata.partitions" in l])
    s.sql(f"select * from (select key, ColumnStatsMetadata.columnName c, ColumnStatsMetadata.minValue mn, ColumnStatsMetadata.maxValue mx, type from hudi_metadata('{out}/sp_cow')) where c in ('d') and type = 6").show(30, False)


def compare():
    m, p, sp = (json.load(open(f"{out}/{x}.json")) for x in ("main", "pr", "spark"))
    for who, r in (("main", m), ("PR", p)):
        bad = [k for k in r if r[k] != sp["plain|" + k]]
        print(f"P1717S {who}: {len(r)} checks, {len(bad)} differ from Spark without pruning")
        for k in bad if who == "PR" else [b for b in bad if b.startswith("rs_cow")]: print(f"P1717S   {who} {k} | got {r[k]} | Spark {sp['plain|' + k]}")
    bad = [k for k in m if sp["default|" + k] != sp["plain|" + k]]
    print(f"P1717S Spark default settings: {len(bad)} of {len(m)} differ from Spark without pruning")
    for k in bad: print(f"P1717S   Spark default {k} | got {sp['default|' + k]} | without pruning {sp['plain|' + k]}")
    fewer = [k for k in m if set(m[k]) - set(p[k])]
    print(f"P1717S PR returns fewer than main: {len(fewer)}; of these, a lost row that Spark returns:", [k for k in fewer if (set(m[k]) - set(p[k])) & set(sp['plain|' + k])] or "none")
    print("P1717S lost rows:", sorted({x for k in fewer for x in set(m[k]) - set(p[k])}))
    print("P1717S same result with one file per row and all rows in one file, PR:", all(p["rs_cow|" + k.split("|")[1]] == p[k] for k in p if k.startswith("rs_one")))
    print("P1717S bare f = 0.1 in Spark", sp["plain|rs_cow|bare f = 0.1"], "PR", p["rs_cow|f = 0.1"], "main", m["rs_cow|f = 0.1"])


if stage == "write": rs_write()
elif stage in ("main", "pr"): rs_read(stage)
elif stage == "compare": compare()
else: spark()
