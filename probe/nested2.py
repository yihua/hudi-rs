# Issue 1726: a timestamp inside a struct, list, map and two levels deep, written by Spark, read by Spark and hudi-rs.
import glob, os, sys
out, mode = sys.argv[1], sys.argv[2]
TS = lambda x: f"timestamp'2026-01-0{x} 00:00:00.123456'"
TYPES = {"list_with_null": ("array<timestamp>", lambda x: f"array({TS(x)}, cast(null as timestamp))"), "struct": ("struct<at: timestamp>", lambda x: f"named_struct('at', {TS(x)})"), "list": ("array<timestamp>", lambda x: f"array({TS(x)}, {TS(x)})"),
         "map": ("map<string, timestamp>", lambda x: f"map('k', {TS(x)})"), "list_of_struct": ("array<struct<at: timestamp, n: int>>", lambda x: f"array(named_struct('at', {TS(x)}, 'n', {x}))"),
         "struct_of_map": ("struct<m: map<string, struct<at: timestamp>>>", lambda x: f"named_struct('m', map('k', named_struct('at', {TS(x)})))"), "null_struct": ("struct<at: timestamp>", lambda x: "cast(null as struct<at: timestamp>)" if x == 2 else f"named_struct('at', {TS(x)})")}
def norm(v):
    import datetime
    if isinstance(v, datetime.datetime): return (v.astimezone(datetime.timezone.utc) if v.tzinfo else v.replace(tzinfo=datetime.timezone.utc)).strftime("%d %H:%M:%S.%f")
    if hasattr(v, "asDict"): v = v.asDict()
    if isinstance(v, list) and v and hasattr(v[0], "asDict"): v = [x.asDict() for x in v]
    if isinstance(v, dict): return sorted((k, norm(x)) for k, x in v.items())
    if isinstance(v, (list, tuple)): return [tuple(map(norm, x)) if isinstance(x, tuple) else norm(x) for x in v]
    return v
def flat(v): return repr(norm(v)).replace("(", "[").replace(")", "]")
if mode == "spark":
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").getOrCreate())
    s.sparkContext.setLogLevel("OFF")
    for ver in ("6", "8", "9"):
        for n, (t, val) in TYPES.items():
            p = f"{out}/v{ver}_{n}"; tb = f"t{ver}_{n}"
            try:
                s.sql(f"create table {tb} (id string, ts bigint, event {t}) using hudi tblproperties (type='mor', primaryKey='id', preCombineField='ts', 'hoodie.write.table.version'='{ver}', 'hoodie.write.auto.upgrade'='false') location '{p}'")
                s.sql(f"set hoodie.write.table.version={ver}"); s.sql("set hoodie.write.auto.upgrade=false")
                s.sql(f"insert into {tb} select 'a', 1, {val(1)}"); s.sql(f"insert into {tb} select 'b', 1, {val(1)}")
                s.sql(f"update {tb} set ts = 2, event = {val(2)} where id = 'a'")
                rows = sorted((r["id"], r["ts"], flat(r["event"])) for r in s.table(tb).collect())
                print(f"P48 v{ver} {n} | spark | {rows}", flush=True)
            except Exception as e: print(f"P48 v{ver} {n} | spark | ERR {str(e)[:700]!r}", flush=True)
else:
    from hudi import HudiTable, HudiReadOptions, HudiQueryType
    for p in sorted(glob.glob(out + "/v*")):
        for what in ("read", "incremental", "compact+read"):
            try:
                q = p
                if what == "compact+read":
                    import shutil
                    if "v6_" in p: continue
                    q = f"{p}__{mode}"; shutil.copytree(p, q); HudiTable(q).compact()
                o = HudiReadOptions().with_query_type(HudiQueryType.Incremental).with_start_timestamp("19700101000000000") if what == "incremental" else HudiReadOptions()
                rows = sorted((r["id"], r["ts"], flat(r["event"])) for b in HudiTable(q).read(o) for r in b.to_pylist())
                print(f"P48 {os.path.basename(p)} | {mode} {what} | {rows}", flush=True)
            except BaseException as e: print(f"P48 {os.path.basename(p)} | {mode} {what} | ERR {type(e).__name__} {str(e)[:170]}".replace("\n", " "), flush=True)
            finally:
                if what == "compact+read" and os.path.isdir(f"{p}__{mode}"): shutil.rmtree(f"{p}__{mode}")
