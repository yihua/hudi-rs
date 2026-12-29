# PR 1737: filters on _hoodie_partition_path, tables written by Spark.
import sys, itertools
OUT, MODE = sys.argv[1], sys.argv[2]
TS = {"a": 1798243200000, "b": 1798329600000, "c": 1798416000000}   # 2026-12-26, -27, -28 UTC
def cases():
    for typ in ("COPY_ON_WRITE", "MERGE_ON_READ"):
        for enc, hive in (("true", "false"), ("true", "true"), ("false", "false"), ("false", "true")):
            yield f"{'cow' if typ[0]=='C' else 'mor'}_enc-{enc}_hive-{hive}", typ, enc, hive, {}
    yield "cow_enc_nometa", "COPY_ON_WRITE", "true", "false", {"hoodie.populate.meta.fields": "false"}
    yield "cow_enc_nomdt", "COPY_ON_WRITE", "true", "false", {"hoodie.metadata.enable": "false"}
    yield "cow_enc_dropcols", "COPY_ON_WRITE", "true", "false", {"hoodie.datasource.write.drop.partition.columns": "true"}
def paths(enc, hive):
    p = "ts=" if hive == "true" else ""
    dec = [f"{p}2026/12/{d}" for d in (26, 27, 28)]
    st = [f"{p}2026%2F12%2F{d}" for d in (26, 27, 28)] if enc == "true" else dec
    return st, dec
def filters(enc, hive):
    st, dec = paths(enc, hive); P = "_hoodie_partition_path"
    yield "none", []
    yield "= stored", [(P, "=", st[0])]
    yield "= decoded", [(P, "=", dec[0])]
    yield "!= stored", [(P, "!=", st[0])]
    yield "!= decoded", [(P, "!=", dec[0])]
    yield "> stored", [(P, ">", st[0])]
    yield "<= stored", [(P, "<=", st[1])]
    yield "< decoded", [(P, "<", dec[1])]
    yield ">= decoded", [(P, ">=", dec[1])]
    yield "in stored", [(P, "IN", [st[0], st[2]])]
    yield "not in stored", [(P, "NOT IN", [st[0], st[2]])]
    yield "ts =", [("ts", "=", str(TS["a"]))]
    yield "ts = and = stored", [("ts", "=", str(TS["a"])), (P, "=", st[0])]
def where(fs):
    o = []
    for c, op, v in fs:
        q = lambda x: x if c == "ts" else f"'{x}'"
        o.append(f"{c} {op} " + ("(" + ", ".join(q(x) for x in v) + ")" if isinstance(v, list) else q(v)))
    return " AND ".join(o) or "1 = 1"
def out(c, f, w, fn):
    try: r = sorted(fn())
    except Exception as e: r = f"ERR {type(e).__name__} {str(e)[:160]}".replace("\n", " ")
    print(f"P5 {c} | {f} | {w} | {r}", flush=True)
if MODE == "spark":
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    for name, typ, enc, hive, extra in cases():
        o = {"hoodie.table.name": "t", "hoodie.datasource.write.table.type": typ, "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "v",
             "hoodie.datasource.write.partitionpath.field": "ts", "hoodie.datasource.write.partitionpath.urlencode": enc, "hoodie.datasource.write.hive_style_partitioning": hive,
             "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.TimestampBasedKeyGenerator", "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS",
             "hoodie.keygen.timebased.output.dateformat": "yyyy/MM/dd", "hoodie.keygen.timebased.timezone": "UTC", "hoodie.compact.inline": "false", **extra}
        p = f"{OUT}/{name}"
        try:
            w = lambda rows, m, op: s.createDataFrame(rows, "id string, ts bigint, v bigint").coalesce(1).write.format("hudi").options(**o).option("hoodie.datasource.write.operation", op).mode(m).save(p)
            w([(k, t, 1) for k, t in TS.items()], "overwrite", "insert")
            if typ[0] == "M": w([("a", TS["a"], 2)], "append", "upsert")
            df = s.read.format("hudi").load(p); df.createOrReplaceTempView("t")
            print(f"P5 {name} | stored | spark | {sorted(str(r[0]) for r in df.select('_hoodie_partition_path').collect())}", flush=True)
        except Exception as e: print(f"P5 {name} | WRITE ERR {str(e)[:300]}".replace("\n", " "), flush=True); continue
        for f, fs in filters(enc, hive): out(name, f, "spark", lambda: [r[0] for r in s.sql(f"select id from t where {where(fs)}").collect()])
else:
    from hudi import HudiReadOptions, HudiTable
    from datafusion import SessionContext
    from hudi import HudiDataFusionDataSource
    import os
    for name, typ, enc, hive, extra in cases():
        p = f"{OUT}/{name}"
        if not os.path.isdir(p): continue
        for f, fs in filters(enc, hive):
            out(name, f, f"{MODE} read", lambda: [x for b in HudiTable(p).read(HudiReadOptions(filters=fs)) for x in b.column("id").to_pylist()])
            def sql():
                c = SessionContext(); c.register_table("t", HudiDataFusionDataSource(p))
                return [x for b in c.sql(f"select id from t where {where(fs)}").collect() for x in b.column(0).to_pylist()]
            out(name, f, f"{MODE} sql", sql)
            if typ[0] == "C" and not extra: out(name, f, f"{MODE} slices", lambda: [x.partition_path for x in HudiTable(p).get_file_slices(HudiReadOptions(filters=fs))])
