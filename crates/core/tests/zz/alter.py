import sys, os, glob, json
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.sql.catalogImplementation", "in-memory")
  .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar").config("spark.ui.enabled", "false").getOrCreate())
s.sparkContext.setLogLevel("OFF"); out = sys.argv[1]
s.sql("set hoodie.schema.on.read.enable=true")
def why(e): return "FAIL " + " / ".join([l.strip()[:300] for l in str(e).split("\n") if "Caused by" in l or "Exception" in l or "Error" in l][:3] or [str(e)[:300]])
def go(f):
    try: return f()
    except Exception as e: return why(e)
def read(t):
    r = []
    for vec in ("true", "false"):
        s.sql(f"set spark.sql.parquet.enableVectorizedReader={vec}")
        r.append(f"vectorized {vec}: " + str(go(lambda: sorted("|".join("null" if v is None else str(v) for v in x) for x in s.sql(f"select id, d from {t}").collect()))))
    s.sql("set spark.sql.parquet.enableVectorizedReader=true")
    return "; ".join(r)
from pyspark.sql.types import *
def avro(base):
    from pyspark.sql import Row
    j = s._jvm; mc = j.org.apache.hudi.common.table.HoodieTableMetaClient.builder().setBasePath(base).setConf(j.org.apache.hudi.hadoop.fs.HadoopFSUtils.getStorageConf(s._jsc.hadoopConfiguration())).build()
    r = j.org.apache.hudi.common.table.TableSchemaResolver(mc)
    return [f for f in json.loads(r.getTableAvroSchema(False).toString())["fields"] if f["name"] == "d"][0]["type"]
def alter(t, base):
    print("P22 before", t, "| table schema d", go(lambda: json.dumps(avro(base))), flush=True)
    print("P22 create", t, go(lambda: s.sql(f"create table {t} using hudi location '{base}'") and "ok"), flush=True)
    print("P22 catalog d", t, go(lambda: str(s.table(t).schema["d"])), "|", read(t), flush=True)
    print("P22 ALTER", t, go(lambda: s.sql(f"alter table {t} alter column d type decimal(3,2)") and "ok"), flush=True)
    print("P22 after", t, "| table schema d", go(lambda: json.dumps(avro(base))), "| catalog", go(lambda: str(s.table(t).schema["d"])), "|", read(t), flush=True)
    if t.endswith("update_b"):
        print("P22 spark update b", t, go(lambda: s.sql(f"update {t} set d = cast(3.00 as decimal(3,2)), v = 2 where id = 'b'") and "ok"), flush=True)
        print("P22 after update", t, "| table schema d", go(lambda: json.dumps(avro(base))), "|", read(t), flush=True)
schema = StructType([StructField("id", StringType(), False), StructField("d", DoubleType(), False), StructField("v", IntegerType(), False)])
for tt in ("cow", "mor"):
    for then in ("altered", "then_update_b"):
        t = f"df_{tt}_{then}"; base = f"{out}/{t}"
        df = s.createDataFrame([("a", 9.995, 1), ("b", 2.5, 1)], schema)
        print("P22 write", t, go(lambda: df.write.format("hudi").option("hoodie.table.name", t).option("hoodie.datasource.write.table.type", "COPY_ON_WRITE" if tt == "cow" else "MERGE_ON_READ").option("hoodie.datasource.write.recordkey.field", "id").option("hoodie.datasource.write.precombine.field", "v").option("hoodie.datasource.write.partitionpath.field", "").option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator").option("hoodie.datasource.write.operation", "insert").mode("overwrite").save(base) or "ok"), flush=True)
        alter(t, base)
for base in sorted(glob.glob(sys.argv[2] + "/*")):
    import shutil
    n = os.path.basename(base); shutil.copytree(base, f"{out}/{n}"); alter(n, f"{out}/{n}")
