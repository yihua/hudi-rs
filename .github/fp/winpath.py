# Throwaway: which local path forms a Windows user can create, append to and read.
import os
import pathlib
import tempfile
import traceback

import pyarrow as pa

import hudi
from hudi import HudiTable

SCHEMA = pa.schema([("id", pa.string()), ("city", pa.string()), ("ts", pa.int64())])


def rows(*ids):
    return pa.table({"id": list(ids), "city": ["sf"] * len(ids), "ts": [1] * len(ids)}, schema=SCHEMA)


def count(table):
    return sum(b.num_rows for b in table.read())


def step(label, fn):
    try:
        out = fn()
        print(f"  OK   {label}" + (f" -> {out}" if out is not None else ""))
        return True, out
    except Exception as e:  # noqa: BLE001
        msg = str(e).splitlines()[0][:220]
        print(f"  FAIL {label}: {type(e).__name__}: {msg}")
        return False, None


root = pathlib.Path(tempfile.mkdtemp())
print("hudi", getattr(hudi, "__version__", "?"), "root", root)
forms = {
    "native backslash (C:\\...)": lambda p: str(p),
    "forward slash (C:/...)": lambda p: p.as_posix(),
    "file URI (file:///C:/...)": lambda p: p.as_uri(),
    "relative (cwd = root)": lambda p: p.name,
}
os.chdir(root)
for i, (name, form) in enumerate(forms.items()):
    for table_type in ("cow", "mor"):
        p = root / f"t{i}_{table_type}"
        uri = form(p)
        print(f"{name} [{table_type}]: {uri}")
        ok, t = step("create", lambda: HudiTable.create(uri, record_key="id", table_type=table_type))
        if ok:
            step("append", lambda: t.append(rows("a", "b")) and None)
            step("read same handle", lambda: count(t))
        step("open + read new handle", lambda: count(HudiTable(uri)))

# A table made with a working form, then opened and read with every form.
src = root / "existing"
made, t = step("make existing table via file URI", lambda: HudiTable.create(src.as_uri(), record_key="id"))
if made:
    step("append", lambda: t.append(rows("a")) and None)
    for name, form in forms.items():
        step(f"read existing via {name}: {form(src)}", lambda: count(HudiTable(form(src))))
