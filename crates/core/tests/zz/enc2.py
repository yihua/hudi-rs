# PR 1737: _hoodie_partition_path filters on table versions 6, 8, 9; snapshot, streamed and incremental reads.
import sys, os, re, glob, json
OUT, MODE, ARG = sys.argv[1], sys.argv[2], (sys.argv[3] if len(sys.argv) > 3 else "")
TS = {26: 1798243200000, 27: 1798329600000, 28: 1798416000000}   # 2026-12-26, -27, -28 UTC
COMMITS = [[("a", 26, 1), ("b", 27, 1), ("c", 28, 1)], [("a", 26, 2), ("d", 27, 2)], [("c", 28, 3)]]
WRITERS = {"r121v6": 6, "r121v8": 8, "r121v9": 9, "r102": None, "r0150": None}
P = "_hoodie_partition_path"
def cases(writers):
    for w in writers:
        for typ in ("COPY_ON_WRITE", "MERGE_ON_READ"):
            for enc, hive in (("true", "false"), ("true", "true"), ("false", "false"), ("false", "true")):
                yield f"{w}_{'cow' if typ[0] == 'C' else 'mor'}_enc-{enc}_hive-{hive}", w, typ, enc, hive
def filters(enc, hive):
    p = "ts=" if hive == "true" else ""
    dec = [f"{p}2026/12/{d}" for d in (26, 27, 28)]
    st = [f"{p}2026%2F12%2F{d}" for d in (26, 27, 28)] if enc == "true" else dec
    ts = ("ts", "=", str(TS[26]))
    return [("none", []), ("= stored", [(P, "=", st[0])]), ("= decoded", [(P, "=", dec[0])]), ("!= stored", [(P, "!=", st[0])]),
            ("!= decoded", [(P, "!=", dec[0])]), ("> stored", [(P, ">", st[0])]), ("<= stored", [(P, "<=", st[1])]),
            ("< decoded", [(P, "<", dec[1])]), (">= decoded", [(P, ">=", dec[1])]), ("in stored", [(P, "IN", [st[0], st[2]])]),
            ("in decoded", [(P, "IN", [dec[0], dec[2]])]), ("not in stored", [(P, "NOT IN", [st[0], st[2]])]),
            ("not in decoded", [(P, "NOT IN", [dec[0], dec[2]])]), ("ts =", [ts]), ("ts = and = stored", [ts, (P, "=", st[0])])]
def where(fs):
    q = lambda c, x: x if c == "ts" else f"'{x}'"
    return " AND ".join(f"{c} {op} " + ("(" + ", ".join(q(c, x) for x in v) + ")" if isinstance(v, list) else q(c, v)) for c, op, v in fs) or "1 = 1"
def expected(t, n, f):
    # The answer computed from the rows written: the stored path of each row against the filter. None for filters on ts.
    enc, hive = ("true" if "enc-true" in t else "false"), ("true" if "hive-true" in t else "false")
    fs = dict(filters(enc, hive))[f]
    if any(c == "ts" for c, _, _ in fs): return None
    lo, hi = {"snapshot": (0, 3), "inc all": (0, 3), "inc c1..c3": (1, 3), "inc c1..c2": (1, 2), "inc c2..c3": (2, 3)}[n]
    live = {}
    for i, rows in enumerate(COMMITS[:hi], 1):
        for k, d, v in rows: live[k] = (i, d, v)
    path = lambda d: ("ts=" if hive == "true" else "") + (f"2026%2F12%2F{d}" if enc == "true" else f"2026/12/{d}")
    ops = {"=": lambda a, b: a == b, "!=": lambda a, b: a != b, ">": lambda a, b: a > b, "<": lambda a, b: a < b, "<=": lambda a, b: a <= b,
           ">=": lambda a, b: a >= b, "IN": lambda a, b: a in b, "NOT IN": lambda a, b: a not in b}
    return sorted(f"{k}{v}" for k, (i, d, v) in live.items() if i > lo and all(ops[op](path(d), x) for _, op, x in fs))
def version(p): return int(re.search(r"hoodie.table.version=(\d+)", open(f"{p}/.hoodie/hoodie.properties").read()).group(1))
def bounds(p):
    v8 = version(p) >= 8; r = []
    for f in glob.glob(f"{p}/.hoodie/timeline/*" if v8 else f"{p}/.hoodie/*"):
        m = re.fullmatch(r"(\d{17})(?:_(\d{17}))?\.(commit|deltacommit)", os.path.basename(f))
        if m: r.append(m.group(2) if v8 else m.group(1))
    r.sort(); assert len(r) == 3 and None not in r, (p, r)
    return {"inc all": (None, r[2]), "inc c1..c3": (r[0], r[2]), "inc c1..c2": (r[0], r[1]), "inc c2..c3": (r[1], r[2])}
def emit(t, read, f, who, fn):
    try: r = sorted(fn())
    except Exception as e: r = "ERR " + f"{type(e).__name__} {str(e)[:200]}".replace("\n", " ")
    print("P5\t" + json.dumps([t, read, f, who, r]), flush=True)
if MODE in ("write", "sparkread"):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
         .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    ws = ARG.split(",") if MODE == "write" else list(WRITERS)
    who = "spark-own" if MODE == "write" else "spark"
    for t, w, typ, enc, hive in cases(ws):
        p = f"{OUT}/{t}"
        if MODE == "write":
            o = {"hoodie.table.name": "t", "hoodie.datasource.write.table.type": typ, "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "v",
                 "hoodie.datasource.write.partitionpath.field": "ts", "hoodie.datasource.write.partitionpath.urlencode": enc, "hoodie.datasource.write.hive_style_partitioning": hive,
                 "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.TimestampBasedKeyGenerator", "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS",
                 "hoodie.keygen.timebased.output.dateformat": "yyyy/MM/dd", "hoodie.keygen.timebased.timezone": "UTC", "hoodie.compact.inline": "false"}
            if WRITERS[w]: o.update({"hoodie.write.table.version": str(WRITERS[w]), "hoodie.write.auto.upgrade": "false"})
            try:
                for i, rows in enumerate(COMMITS):
                    (s.createDataFrame([(k, TS[d], v) for k, d, v in rows], "id string, ts bigint, v bigint").coalesce(1).write.format("hudi").options(**o)
                     .option("hoodie.datasource.write.operation", "upsert" if i else "insert").mode("append" if i else "overwrite").save(p))
            except Exception as e: print(f"INFO {t} WRITE ERR {str(e)[:300]}".replace("\n", " "), flush=True); continue
        if not os.path.isdir(p): continue
        views = {"snapshot": s.read.format("hudi").load(p)}
        for n, (b, e) in bounds(p).items():
            views[n] = (s.read.format("hudi").option("hoodie.datasource.query.type", "incremental").option("hoodie.datasource.read.begin.instanttime", b or "000")
                        .option("hoodie.datasource.read.end.instanttime", e).load(p))
        if MODE == "sparkread":
            props = [l.strip() for l in open(f"{p}/.hoodie/hoodie.properties") if "keygen" in l.lower() or "partition" in l]
            print(f"INFO {t} props {props}", flush=True)
            try: views["snapshot"].select(P).collect()
            except Exception as e: print(f"INFO {t} version {version(p)} SPARK 1.2.1 CANNOT READ: {str(e)[:700]}".replace("\n", " "), flush=True)
            else: print(f"INFO {t} version {version(p)} stored {sorted({str(r[0]) for r in views['snapshot'].select(P).collect()})} "
                  f"logs {len([f for f in glob.glob(p + '/**/.*log*', recursive=True) if '/.hoodie/' not in f and not f.endswith('.crc')])} bounds {bounds(p)}", flush=True)
        for n, df in views.items():
            df.createOrReplaceTempView("t")
            for f, fs in filters(enc, hive): emit(t, n, f, who, lambda: [f"{r[0]}{r[1]}" for r in s.sql(f"select id, v from t where {where(fs)}").collect()])
elif MODE == "rs":
    from hudi import HudiReadOptions, HudiTable, HudiQueryType, HudiDataFusionDataSource
    from datafusion import SessionContext
    rows = lambda bs: [f"{a}{b}" for x in bs for a, b in zip(x.column("id").to_pylist(), x.column("v").to_pylist())]
    for t, w, typ, enc, hive in cases(WRITERS):
        p = f"{OUT}/{t}"
        if not os.path.isdir(p): continue
        for f, fs in filters(enc, hive):
            emit(t, "snapshot", f, ARG, lambda: rows(HudiTable(p).read(HudiReadOptions(filters=fs))))
            emit(t, "stream", f, ARG, lambda: rows(HudiTable(p).read_stream(HudiReadOptions(filters=fs))))
            emit(t, "stream batch 1", f, ARG, lambda: rows(HudiTable(p).read_stream(HudiReadOptions(filters=fs).with_batch_size(1))))
            def sql():
                c = SessionContext(); c.register_table("t", HudiDataFusionDataSource(p))
                return rows(c.sql(f"select id, v from t where {where(fs)}").collect())
            emit(t, "sql", f, ARG, sql)
            for n, (b, e) in bounds(p).items():
                o = HudiReadOptions(filters=fs).with_query_type(HudiQueryType.Incremental).with_end_timestamp(e)
                emit(t, n, f, ARG, lambda: rows(HudiTable(p).read(o.with_start_timestamp(b) if b else o)))
else:
    from collections import Counter, defaultdict
    d = {}
    for l in open(OUT):
        if l.startswith("P5\t"): t, n, f, w, r = json.loads(l[3:]); d[t, n, f, w] = r
    model = Counter()
    for (t, n, f, w), r in d.items():
        if w == "spark" and not isinstance(r, str) and expected(t, n, f) is not None:
            model["same" if expected(t, n, f) == r else "DIFF"] += 1
            if expected(t, n, f) != r: print("MODEL", t, n, f, "spark", r, "expected", expected(t, n, f))
    print("COUNT expected-from-rows against Spark 1.2.1:", dict(model))
    unread = Counter()
    def truth(t, n, f):
        n = n if n.startswith("inc") else "snapshot"; r = d.get((t, n, f, "spark"), "MISSING")
        if isinstance(r, str) and expected(t, n, f) is not None: unread[t, n] += 1; return ["EXPECTED"] + expected(t, n, f)
        return r
    cnt = defaultdict(Counter); bad = defaultdict(list)
    for (t, n, f, w), r in sorted(d.items()):
        if w in ("spark", "spark-own"): continue
        s = truth(t, n, f); by = "spark"
        if s and s[0] == "EXPECTED": s, by = s[1:], "expected"
        kind = "ts" if f.startswith("ts") else ("none" if f == "none" else "path")
        ok = r == s and not isinstance(s, str)
        cnt[w, kind, t.split("_")[0], n.split()[0], "by " + by]["same" if ok else "DIFF"] += 1
        if not ok: bad[w, kind, n, f, str(s), str(r)].append(t)
        if w in ("pr", "merged"):
            m = d.get((t, n, f, "main"), "MISSING")
            if isinstance(m, str) or isinstance(r, str): cnt[w, kind, "vs-main", n.split()[0]]["error" if m != r else "same error"] += 1
            else:
                lost = list((Counter(m) - Counter(r)).elements()); cnt[w, kind, "vs-main", n.split()[0]]["lost" if lost else ("more" if r != m else "same")] += 1
                if lost: print("LOST", w, t, n, f, "main", m, "now", r, "spark", s)
    for k, v in sorted(cnt.items()): print("COUNT", *k, dict(v))
    for (w, k, n, f, s, r), ts in sorted(bad.items()): print("DIFF", w, "|", k, "|", n, "|", f, "| spark", s, "| got", r, "|", len(ts), "tables:", " ".join(ts))
    print("SPARK UNREADABLE", sorted({t for t, _ in unread}), sorted({n for _, n in unread}))
    print("ROWS", len(d), "empty spark path answers", sum(1 for (t, n, f, w), r in d.items() if w == "spark" and r == []), "non-empty", sum(1 for (t, n, f, w), r in d.items() if w == "spark" and r and not isinstance(r, str)))
