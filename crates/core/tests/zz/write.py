import os, re, sys
from pyspark.sql import SparkSession
out, stage = sys.argv[1], sys.argv[2]
s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer").getOrCreate())
s.sparkContext.setLogLevel("ERROR")


def write(name, i, kind="COPY_ON_WRITE", **more):
    (s.createDataFrame([("a", i, "p"), ("k%d" % i, i, "p")], "id string, ts long, part string").write.format("hudi").mode("append")
     .option("hoodie.table.name", name).option("hoodie.datasource.write.recordkey.field", "id").option("hoodie.datasource.write.precombine.field", "ts")
     .option("hoodie.datasource.write.partitionpath.field", "part").option("hoodie.datasource.write.table.type", kind)
     .option("hoodie.cleaner.commits.retained", "1").option("hoodie.keep.min.commits", "2").option("hoodie.keep.max.commits", "3")
     .option("hoodie.metadata.enable", "false").options(**more).save(out + "/" + name))


def props(name): return out + "/" + name + "/.hoodie/hoodie.properties"


def java(name):
    j = s._jvm
    conf = j.org.apache.hudi.hadoop.fs.HadoopFSUtils.getStorageConf(s.sparkContext._jsc.hadoopConfiguration())
    mc = j.org.apache.hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(out + "/" + name).build()
    def l(t): return sorted({i.getTimestamp() + " " + i.getAction() for i in t.getInstants() if i.getState().toString() == "COMPLETED"})
    archived, active = l(mc.getArchivedTimeline()), l(mc.getActiveTimeline())
    print("P1411 Java", name, "archived", len(archived), ",".join(archived))
    print("P1411 Java", name, "active", len(active), ",".join(active))
    return archived, active


if stage == "old":
    for i in range(12): write("old", i)
    print("P1411 0.10.1 wrote", [l.strip() for l in open(props("old")) if "table.version" in l], sorted(os.listdir(out + "/old/.hoodie/archived")))
else:
    write("old", 100)
    print("P1411 0.15.0 upgraded", [l.strip() for l in open(props("old")) if "table.version" in l], sorted(f for f in os.listdir(out + "/old/.hoodie/archived") if not f.startswith(".") or "archive" in f))
    archived, active = java("old")
    open(out + "/old.start", "w").write(archived[0].split()[0])
    for i in range(2): write("switched", i, "MERGE_ON_READ")
    p = open(props("switched")).read(); assert "MERGE_ON_READ" in p
    open(props("switched"), "w").write(re.sub("(?m)^hoodie.table.checksum=.*\n", "", p).replace("MERGE_ON_READ", "COPY_ON_WRITE"))
    crc = out + "/switched/.hoodie/.hoodie.properties.crc"
    if os.path.exists(crc): os.remove(crc)
    for i in range(2, 14): write("switched", i)
    archived, active = java("switched")
    old = [x.split()[0] for x in active if x.endswith("deltacommit")]
    start = str(int(old[-1]) + 1) if old else "0"
    open(out + "/switched.start", "w").write(start)
    want = sorted({x for x in archived + active if x.split()[0] >= start and x.split()[1] in ("commit", "deltacommit", "replacecommit")})
    print("P1411 Java switched from", start, "expected", len(want), ",".join(want))
