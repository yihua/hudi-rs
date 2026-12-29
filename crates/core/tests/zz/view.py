# PR 1024: staged file, committed with a schema whose label column is string, large_string or string_view.
import sys, os, json, glob, traceback
OUT, MODE = sys.argv[1], sys.argv[2]
KINDS = ["string", "large_string", "string_view"]
STEPS = ["staged", "then_other_partition", "then_same_partition"]
if MODE in ("main", "pr"):
    import pyarrow as pa
    from hudi import HudiTable, HudiCreateHandle, HudiReadOptions
    def rows(k, label, city, staged=False, ty=None):
        d = {"id": pa.array([k]), "label": pa.array([label]).cast(ty or pa.string()), "city": pa.array([city]), "v": pa.array([1], pa.int64())}
        if staged: d = {"_hoodie_record_key": pa.array([k]), **d}
        return pa.table(d)
    def idx(base):
        for f in glob.glob(base + "/.hoodie/.index_defs/index.json"):
            j = json.load(open(f)); s = json.dumps(j)
            return {k: v.get("sourceFields") for k, v in j.get("indexDefinitions", {}).items()}
    def show(t, base, name):
        o = HudiReadOptions(filters=[("label", "=", "zzz")])
        n = sum(b.num_rows for b in HudiTable(base).read(o)); a = sum(b.num_rows for b in HudiTable(base).read())
        print(f"P1 {name}: hudi-rs label='zzz' {n}, all rows {a}; column stats fields {idx(base)}", flush=True)
    for kind in KINDS:
        for n in range(1, 4):
            name = f"{MODE}/{kind}/{STEPS[n-1]}"; base = f"{OUT}/{name}"; os.makedirs(os.path.dirname(base), exist_ok=True)
            try:
                ty = getattr(pa, kind)()
                t = HudiTable.create(base, record_key="id", partition_by="city", record_index_enabled=False)
                t.append(rows("a", "aaa", "sf"))
                sch = pa.schema([("id", pa.string()), ("label", ty), ("city", pa.string()), ("v", pa.int64())])
                ins = t.start_commit("insert")
                h = HudiCreateHandle(t.base_url, hudi_options=t.hudi_options(), storage_options=t.storage_options(), data_schema=t.get_schema(),
                    instant=ins, partition_path="city=sf", file_id="group-9", write_token="0-1-0", task_partition_id=0)
                h.create_marker(); h.write(rows("z", "zzz", "sf", True)); st = h.close()
                t.commit(ins, [st], sch)
                if n >= 2: HudiTable(base).append(rows("c", "mmm", "ny"))
                if n >= 3: HudiTable(base).append(rows("d", "bbb", "sf"))
                show(t, base, name)
            except Exception as e: print(f"P1 {name}: {type(e).__name__} {str(e)[:300]}", flush=True)
else:
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    for v in ("main", "pr"):
        for kind in KINDS:
            for st in STEPS:
                b = f"{OUT}/{v}/{kind}/{st}"
                if not os.path.isdir(b + "/.hoodie"): continue
                try:
                    r = []
                    for skip in ("true", "false"):
                        df = s.read.format("hudi").option("hoodie.metadata.enable", "true").option("hoodie.enable.data.skipping", skip).load(b)
                        r.append((df.where("label = 'zzz'").count(), df.count()))
                    print(f"P1 Spark {v}/{kind}/{st}: skipping on (label='zzz', all) {r[0]}, off {r[1]}", flush=True)
                except Exception as e: print(f"P1 Spark {v}/{kind}/{st}: ERR {str(e)[:400]}", flush=True)
