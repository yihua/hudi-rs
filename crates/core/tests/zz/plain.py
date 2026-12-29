"""Which Parquet filter drops zeros and NaN: plain Parquet without Hudi, and files from Hudi tables. plain.py <tables dir>"""
import glob, sys
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
out = sys.argv[1]
s = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate(); s.sparkContext.setLogLevel("ERROR")
hc = s.sparkContext._jsc.hadoopConfiguration()
N, NAN = 2000, float("nan")
sets = {"few": [-0.0, 0.0, 1.0, NAN], "only 0.0": [0.0] * N, "only -0.0": [-0.0] * N, "both zeros": [-0.0, 0.0] * N, "zeros, one": [-0.0, 0.0, 1.0] * N, "with NaN": [1.0, 2.0, NAN] * N}
for name, vals in sets.items():
    s.createDataFrame([(float(v),) for v in vals], "d double").coalesce(1).write.mode("overwrite").parquet(f"{out}/plain/{name}")
W = ["d = -0.0D", "d <= -0.0D", "d = 0.0D", "d >= 0.0D", "d = double('NaN')", "d > double('Infinity')"]
K = ["stats", "dictionary", "columnindex", "recordlevel", "bloom"]
def info(files):
    r = set()
    for f in files:
        c = [x for g in [pq.ParquetFile(f).metadata.row_group(0)] for x in [g.column(i) for i in range(g.num_columns)] if x.path_in_schema == "d"][0]
        st = c.statistics; r.add((c.encodings, st and st.has_min_max and (st.min, st.max)))
    return sorted(map(str, r))
def show(label, path, files):
    print(f"PNZ1 {label} | d column: {info(files)[:4]}")
    for w in W:
        s.conf.set("spark.sql.parquet.filterPushdown", "false"); want = s.read.parquet(path).where(w).count(); s.conf.set("spark.sql.parquet.filterPushdown", "true"); got = {}
        for on in ["all"] + K:
            for k in K: hc.set(f"parquet.filter.{k}.enabled", str(on in ("all", k)).lower())
            got[on] = s.read.parquet(path).where(w).count()
        print(f"PNZ1 {label} | {w} | pushdown off {want} | {'SAME' if set(got.values()) == {want} else got}", flush=True)
for name in sets: show("Spark plain Parquet, " + name, f"{out}/plain/{name}", glob.glob(f"{out}/plain/{name}/*.parquet"))
for t in ("rs_cow", "rs_one", "sp_cow"):
    show("files of " + t, f"{out}/{t}/part=p" if glob.glob(f"{out}/{t}/part=p") else f"{out}/{t}/p", glob.glob(f"{out}/{t}/**/*.parquet", recursive=True) and [f for f in glob.glob(f"{out}/{t}/**/*.parquet", recursive=True) if ".hoodie" not in f])
