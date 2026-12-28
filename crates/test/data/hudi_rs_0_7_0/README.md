<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.

-->
# Tables written by hudi-rs 0.7.0

[generate.py](generate.py) wrote these tables with the published `hudi` 0.7.0 package. `python/tests/test_upgrade.py`
reads and writes copies of them with the current build. Don't regenerate them with a newer build.

Each table has an insert of keys `a`, `b` and `c`, an upsert of `a` and a delete of `c`, which leaves `a` with `v = 2`
and `b` with `v = 1`.

| Table | Partitioned by `city` | Metadata table | Settings in `hoodie.properties` |
|---|---|---|---|
| `cow`, `mor` | yes | yes | defaults |
| `cow_no_metadata_table`, `mor_no_metadata_table` | yes | no | defaults |
| `cow_stored_settings`, `mor_stored_settings` | no | no | a multi-writer concurrency mode, a file system lock provider and file group reader version 1 |
