import tempfile

import pyarrow as pa
from hudi import HudiTable


def rows(id, op, city):
    return pa.table({"id": [id], "op": [op], "city": [city]})


options = {"hoodie.payload.delete.field": "op", "hoodie.payload.delete.marker": "D"}
for name, marked in [("new key", rows("n", "D", "sf")), ("other partition", rows("a", "D", "ny"))]:
    path = tempfile.mkdtemp()
    HudiTable.create(path, record_key="id", partition_by="city", table_type="mor", hudi_options=options)
    HudiTable(path).append(rows("a", "I", "sf"))
    HudiTable(path).upsert(marked)
    print(name, sorted((r["id"], r["op"], r["city"]) for batch in HudiTable(path).read() for r in batch.to_pylist()))
