# PR 1739: (1) is a lost commit found, (2) are healthy tables left alone. Spark 3.5.5 / Hudi 1.2.1 and hudi-rs main write the tables.
import sys, os, shutil, glob
OUT, MODE = sys.argv[1], sys.argv[2]
W = f"{OUT}/work"
ISSUE = ["issue_cow", "issue_mor"]
LOST = ["lost_spark_cow_insert", "lost_spark_cow_update", "lost_spark_mor_insert", "lost_spark_mor_update", "lost_rs_cow_insert", "lost_rs_cow_update", "lost_rs_mor_insert", "lost_rs_mor_update"]
OK = ["ok_rebuilt_spark_cow", "ok_rebuilt_spark_mor", "ok_rebuilt_rs_cow", "ok_rebuilt_rs_mor", "ok_rebuilt_no_clean_rs_cow"]
SQL = ["ok_late_compaction", "ok_late_compaction_mdt_built_meanwhile", "ok_rollback_restore", "ok_record_index_built_late"]
ALL = ISSUE + LOST + OK + SQL
def out(c, w, what, fn):
    try: r = fn()
    except Exception as e: r = f"ERR {type(e).__name__} {str(e)[:360]}".replace("\n", " ")
    print(f"P9 {c} | {w} | {what} | {r}", flush=True); return r
def lose(p, step):
    # the metadata table goes back to its state before the last commit; the data table keeps the commit
    m, b = f"{p}/.hoodie/metadata", f"{OUT}/keep"; shutil.rmtree(b, ignore_errors=True); shutil.copytree(m, b); step(); shutil.rmtree(m); shutil.copytree(b, m)
if MODE.startswith("spark"):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    def q(p, m): return " ".join(sorted(f"{r['id']}/{r['ts']}" for r in s.read.format("hudi").option("hoodie.metadata.enable", m).option("hoodie.enable.data.skipping", "false").load(p).select("id", "ts").collect()))
    B = {"hoodie.table.name": "t", "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.partitionpath.field": "p",
         "hoodie.datasource.write.hive_style_partitioning": "true", "hoodie.compact.inline": "false", "hoodie.clean.automatic": "false", "hoodie.parquet.small.file.limit": "0"}
    CLEAN = {"hoodie.clean.automatic": "true", "hoodie.clean.commits.retained": "1", "hoodie.clean.async": "false"}
    def w(p, rows, op="upsert", mode="append", **o):
        s.createDataFrame(rows, "id string, city string, ts bigint, p string").coalesce(1).write.format("hudi").options(**{**B, **o.pop("o", {})}).option("hoodie.datasource.write.operation", op).mode(mode).save(p)
if MODE == "rs-write" or MODE in ("main", "pr"):
    import pyarrow as pa
    from hudi import HudiTable
    SC = pa.schema([("id", pa.string()), ("city", pa.string()), ("ts", pa.int64()), ("p", pa.string())])
    t = lambda *rows: pa.Table.from_pylist([dict(zip(("id", "city", "ts", "p"), r)) for r in rows], schema=SC)
if MODE == "rs-write":
    for c in LOST + OK:
        if "_rs_" not in c: continue
        def go():
            p = f"{W}/{c}"; mor = "_mor" in c
            HudiTable.create(p, record_key="id", table_type="mor" if mor else "cow", ordering_fields="ts", partition_by="p", table_name="t")
            HudiTable(p).append(t(("a", "oslo", 1, "x"), ("b", "rome", 1, "x")))
            for i in (2, 3, 4): HudiTable(p).upsert(t(("a", "oslo", i, "x")))
            if c.startswith("lost"): lose(p, lambda: HudiTable(p).append(t(("c", "kyiv", 5, "z"))) if "insert" in c else HudiTable(p).upsert(t(("b", "lima", 5, "x"))))
            return "written"
        out(c, "hudi-rs main", "writes", go)
elif MODE == "spark-write":
    s.sql("set hoodie.write.lock.provider=org.apache.hudi.client.transaction.lock.InProcessLockProvider"); s.sql("set hoodie.clean.automatic=false")
    for c in ISSUE:
        def go():
            p = f"{W}/{c}"
            s.sql(f"create table {c} (id string, city string, ts bigint, p string) using hudi partitioned by (p) tblproperties (type = '{c[-3:]}', primaryKey = 'id', preCombineField = 'ts', 'hoodie.metadata.global.record.level.index.enable' = 'true') location '{p}'")
            s.sql(f"insert into {c} values ('a', 'oslo', 1, 'x'), ('b', 'rome', 1, 'y')"); s.sql(f"update {c} set ts = 2 where id = 'a'"); s.sql(f"update {c} set ts = 3 where id = 'a'")
            s.sql(f"call run_clean(table => '{c}', retain_commits => 1)")
            for f in glob.glob(f"{p}/.hoodie/timeline/*.clean"): os.remove(f)
            s.sql(f"update {c} set ts = 4 where id = 'b'")
            k = s.sql(f"call show_commits(table => '{c}', limit => 1)").collect()[0][0]
            s.sql(f"call create_savepoint(table => '{c}', commit_time => '{k}')"); s.sql(f"update {c} set city = 'lima' where id = 'b'")
            s.sql(f"call rollback_to_savepoint(table => '{c}', instant_time => '{k}')"); s.sql(f"insert into {c} values ('c', 'kyiv', 5, 'z')")
            try: s.sql(f"create index idx_city on {c} (city)"); r = "create index ok"
            except Exception as e: r = "create index failed"
            return r
        out(c, "Spark", "writes", go)
    for c in LOST + OK:
        def go():
            p = f"{W}/{c}"; o = {"hoodie.datasource.write.table.type": "MERGE_ON_READ" if "_mor" in c else "COPY_ON_WRITE"}
            if "_spark_" in c:
                w(p, [("a", "oslo", 1, "x"), ("b", "rome", 1, "x")], "insert", "overwrite", o=o)
                for i in (2, 3, 4): w(p, [("a", "oslo", i, "x")], o=o)
            if c.startswith("lost") and "_spark_" in c: lose(p, lambda: w(p, [("c", "kyiv", 5, "z")], "insert", o=o) if "insert" in c else w(p, [("b", "lima", 5, "x")], o=o))
            if c.startswith("ok"):
                off = {**o, "hoodie.metadata.enable": "false"}
                x = {} if "no_clean" in c else {**CLEAN, **({"hoodie.compact.inline": "true", "hoodie.compact.inline.max.delta.commits": "1"} if "_mor" in c else {})}
                for i in (5, 6, 7): w(p, [("a", "oslo", i, "x")], o={**off, **x})
                gone = not os.path.isdir(f"{p}/.hoodie/metadata"); w(p, [("a", "oslo", 8, "x")], o={**o, "hoodie.metadata.enable": "true"})
                cl = len(glob.glob(f"{p}/.hoodie/timeline/*.clean")); return f"metadata table removed while off: {gone}, there now: {os.path.isdir(p + '/.hoodie/metadata')}, cleans {cl}"
            return "written"
        out(c, "Spark", "writes", go)
    for c in SQL:
        def go():
            p = f"{W}/{c}"; mor = "compaction" in c; off = "meanwhile" in c; rli = "built_late" in c
            if off: s.sql("set hoodie.metadata.enable=false")
            s.sql(f"create table {c} (id string, city string, ts bigint, p string) using hudi partitioned by (p) tblproperties (type = '{'mor' if mor else 'cow'}', primaryKey = 'id', preCombineField = 'ts') location '{p}'")
            s.sql(f"insert into {c} values ('a', 'oslo', 1, 'x'), ('b', 'rome', 1, 'y')"); s.sql(f"update {c} set ts = 2 where id = 'a'")
            if mor:
                s.sql(f"call run_compaction(op => 'schedule', table => '{c}')"); s.sql(f"update {c} set ts = 3 where id = 'b'"); s.sql(f"insert into {c} values ('d', 'pune', 1, 'z')")
                s.sql("set hoodie.metadata.enable=true"); s.sql(f"update {c} set ts = 4 where id = 'b'")
                s.sql(f"call run_compaction(op => 'run', table => '{c}')")
            elif rli:
                s.sql(f"update {c} set ts = 3 where id = 'a'"); s.sql(f"call run_clean(table => '{c}', retain_commits => 1)"); s.sql(f"create index record_index on {c} (id)")
            else:
                last = lambda: s.sql(f"call show_commits(table => '{c}', limit => 1)").collect()[0][0]
                k = last(); s.sql(f"call create_savepoint(table => '{c}', commit_time => '{k}')"); s.sql(f"update {c} set ts = 50 where id = 'b'"); s.sql(f"call rollback_to_savepoint(table => '{c}', instant_time => '{k}')")
                s.sql(f"insert into {c} values ('d', 'pune', 1, 'z')"); s.sql(f"call rollback_to_instant(table => '{c}', instant_time => '{last()}')"); s.sql(f"update {c} set ts = 5 where id = 'b'")
            return "timeline " + " ".join(sorted(os.path.basename(f).split(".", 1)[1] for f in glob.glob(f"{p}/.hoodie/timeline/*") if not f.endswith(("requested", "inflight")) and os.path.isfile(f)))
        out(c, "Spark", "writes", go); s.sql("set hoodie.metadata.enable=true")
    for c in ALL:
        p = f"{W}/{c}"; out(c, "Spark", "reads", lambda: f"without the metadata table {q(p, 'false')} | with it {q(p, 'true')}")
        for v in ("main", "pr"): shutil.copytree(p, f"{OUT}/{v}/{c}", dirs_exist_ok=True)
elif MODE == "spark-read":
    for c in ALL:
        for v in ("main", "pr"): out(c, v, "Spark reads after the upsert, without the metadata table", lambda: q(f"{OUT}/{v}/{c}", "false"))
else:
    for c in ALL:
        p = f"{OUT}/{MODE}/{c}"
        rd = lambda: " ".join(sorted(f"{r['id']}/{r['ts']}" for b in HudiTable(p).read() for r in b.to_pylist()))
        out(c, MODE, "reads", rd)
        r = ("a", "x") if c.startswith("ok") else ("b", "x") if "update" in c else ("c", "z")
        out(c, MODE, f"upsert of {r[0]}", lambda: (HudiTable(p).upsert(t((r[0], "new", 99, r[1]))), "ok, then reads " + rd())[1])
    # which writes the check covers, on a table whose lost commit it can see
    src = f"{W}/lost_rs_mor_insert"; row = t(("c", "new", 99, "z"))
    def staged(p):
        h = HudiTable(p); i = h.start_commit("upsert"); return h.commit(i, [], SC)
    for n, f in {"append": lambda p: HudiTable(p).append(row), "upsert": lambda p: HudiTable(p).upsert(row), "update": lambda p: HudiTable(p).update("id = 'c'", {"ts": 99}), "delete": lambda p: HudiTable(p).delete("id = 'c'"),
                 "delete_keys": lambda p: HudiTable(p).delete_keys(["c"]), "delete_records": lambda p: HudiTable(p).delete_records(row), "overwrite": lambda p: HudiTable(p).overwrite(row), "compact": lambda p: HudiTable(p).compact(), "start_commit and commit": staged}.items():
        p = f"{OUT}/{MODE}/path_{n.split()[0]}"; shutil.copytree(src, p); out("paths", MODE, n, lambda: f(p))
