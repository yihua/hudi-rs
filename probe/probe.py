import glob, os, sys, tempfile
import pyarrow as pa
from hudi import HudiTable
who = sys.argv[1]
def t(ids, v, w=None, city=None):
    d = {"id": ids, "v": v}
    if w is not None: d["w"] = w
    if city is not None: d["city"] = city
    return pa.table(d)
def rows(p):
    return sorted(tuple(str(r.get(c)) for c in ("id", "v", "w", "city") if c in r) for b in HudiTable(p).read() for r in b.to_pylist())
def timeline(p): return len(glob.glob(p + "/.hoodie/timeline/*")) + len(glob.glob(p + "/.hoodie/*.commit"))
for ver in ("8", "9", "6"):
    for part in (None, "city"):
        for mdt in (True, False):
            for name, batch in (("only new keys", t(["n"], [9], city=["sf"])), ("stored key", t(["a"], [9], city=["sf"])), ("stored and new", t(["a", "n"], [9, 9], city=["sf", "sf"])),
                                ("all columns named", t(["a"], [9], [9], ["sf"])), ("empty batch", t(["a"], [9], city=["sf"]).slice(0, 0))):
                p = tempfile.mkdtemp()
                label = f"P50 v{ver} part={part} mdt={mdt} | {name}"
                try:
                    HudiTable.create(p, record_key="id", partition_by=part, metadata_table_enabled=mdt, hudi_options={"hoodie.populate.meta.fields": "false", "hoodie.write.table.version": ver})
                    HudiTable(p).append(t(["a", "b"], [1, 2], [10, 20], ["sf", "sf"]))
                except BaseException as e:
                    print(label, "|", who, "| SETUP", str(e)[:150].replace("\n", " ")); continue
                n = timeline(p)
                try:
                    cols = ["v", "w"] if name == "all columns named" else ["v"]
                    HudiTable(p).upsert(batch, update_columns=cols); res = "OK"
                except BaseException as e: res = "ERR " + str(e)[:150].replace("\n", " ")
                print(label, "|", who, "|", res, "|", rows(p), "| timeline +", timeline(p) - n, flush=True)
