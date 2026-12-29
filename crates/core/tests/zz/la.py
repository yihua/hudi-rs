# #1680 / A239: do the released Python wheels already miss rows on the timestamp partitioned tables?
import sys, importlib.metadata as im
from hudi import HudiTable, HudiReadOptions
base, who = sys.argv[1], sys.argv[2]
print(f"P9 {who} hudi {im.version('hudi')}", flush=True)
for z in ("UTC", "America_Los_Angeles"):
    for t in ("sql_enc_false", "sql_enc_true", "df_enc_false_hive_true", "df_enc_true_hive_true"):
        o = []
        for f in ([], [("ts", ">", "2024-01-01T10:00:00Z")], [("ts", ">=", "2024-01-01T10:00:00.5Z")], [("ts", "=", "2024-01-01T12:00:00Z")]):
            try: r = "".join(sorted(x["id"] for b in HudiTable(f"{base}/{z}/{t}").read(HudiReadOptions(filters=f)) for x in b.to_pylist())) or "NO ROWS"
            except Exception as e: r = f"ERR {type(e).__name__} {str(e)[:140]}".replace("\n", " ")
            o.append((" ".join(f[0][1:]) if f else "all") + ": " + r)
        print(f"P9 {who} | {z} {t} | " + " | ".join(o), flush=True)
