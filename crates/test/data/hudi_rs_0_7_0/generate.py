#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
"""Write the tables of this folder with the published hudi 0.7.0 package.

  pip install hudi==0.7.0 pyarrow==27.0.0
  python generate.py <output folder>
"""

import sys
import tempfile
import zipfile
from pathlib import Path

import hudi
import pyarrow as pa
from hudi import HudiTable

STORED_SETTINGS = {
    "hoodie.write.concurrency.mode": "OPTIMISTIC_CONCURRENCY_CONTROL",
    "hoodie.write.lock.provider": "org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider",
    "hoodie.read.file.group.reader.version": "1",
}


def batch(ids, value):
    cities = [{"a": "sf", "b": "sf", "c": "la"}[key] for key in ids]
    return pa.table({"id": ids, "city": cities, "v": pa.array([value] * len(ids), pa.int64())})


TABLES = {
    "cow": {"table_type": "cow", "partition_by": ["city"]},
    "cow_no_metadata_table": {
        "table_type": "cow",
        "partition_by": ["city"],
        "metadata_table_enabled": False,
    },
    "cow_stored_settings": {
        "table_type": "cow",
        "metadata_table_enabled": False,
        "hudi_options": STORED_SETTINGS,
    },
    "mor": {"table_type": "mor", "partition_by": ["city"]},
    "mor_no_metadata_table": {
        "table_type": "mor",
        "partition_by": ["city"],
        "metadata_table_enabled": False,
    },
    "mor_stored_settings": {
        "table_type": "mor",
        "metadata_table_enabled": False,
        "hudi_options": STORED_SETTINGS,
    },
}


def main(output):
    assert hudi.__version__ == "0.7.0", hudi.__version__
    output.mkdir(parents=True, exist_ok=True)
    for name, options in TABLES.items():
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, name)
            HudiTable.create(
                str(path), record_key="id", ordering_fields=["v"], table_name="t", **options
            )
            HudiTable(str(path)).append(batch(["a", "b", "c"], 1))
            HudiTable(str(path)).upsert(batch(["a"], 2))
            key = ("c", "city=la") if "partition_by" in options else "c"
            HudiTable(str(path)).delete_keys([key])
            with zipfile.ZipFile(
                output / f"{name}.zip", "w", zipfile.ZIP_DEFLATED, compresslevel=9
            ) as archive:
                for file in sorted(path.rglob("*")):
                    archive.write(file, file.relative_to(folder))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
