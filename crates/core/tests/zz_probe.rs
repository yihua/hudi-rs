//! Compares key and timestamp filters with a brute-force answer.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use futures::TryStreamExt;
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table};
use hudi_core::write::{CommitOptions, CreateHandle, WriteOperationType};

fn ids(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = vec![];
    for b in batches {
        let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let at = b.column_by_name("ts").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        for i in 0..b.num_rows() {
            out.push(format!("{}@{}", id.value(i), at.value(i)));
        }
    }
    out.sort();
    out
}

#[tokio::test]
async fn keys_and_times() {
    let utc = || DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let (mut queries, mut fewer, mut more, mut failed) = (0, 0, 0, 0);
    // The folder's local hour is `hour - shift`; the row is at `hour`:00:00.5 UTC.
    for kind in ["cow", "mor"] {
        for fraction in [false, true] {
            for two_columns in [false, true] {
                for shift in [0i64, 8] {
                    for order in [[12i64, 9], [9, 12]] {
                        let dir = tempfile::tempdir().unwrap();
                        let path = dir.path().to_str().unwrap();
                        let mut fields = vec![
                            Field::new("id", DataType::Utf8, false),
                            Field::new("ts", utc(), false),
                        ];
                        if two_columns {
                            fields.push(Field::new("region", DataType::Utf8, false));
                        }
                        let schema = Arc::new(Schema::new(fields));
                        let parts: Vec<&str> = if two_columns { vec!["ts", "region"] } else { vec!["ts"] };
                        let mut table = Table::create(path)
                            .with_table_name("t")
                            .with_table_type(TableTypeValue::CopyOnWrite)
                            .with_record_key_fields(["id"])
                            .with_partition_fields(parts)
                            .with_record_index_enabled(true)
                            .with_option("hoodie.datasource.write.partitionpath.urlencode", "true")
                            .create()
                            .await
                            .unwrap();
                        let mut rows: Vec<(String, i64, i64)> = vec![];
                        for hour in order {
                            let instant = table.start_commit(WriteOperationType::Insert).await.unwrap();
                            let end = if fraction { ".5" } else { "" };
                            let mut folder = format!("ts=1970-01-01 {:02}%3A00%3A00{end}", hour - shift);
                            if two_columns {
                                folder += "/region=us";
                            }
                            let mut handle = CreateHandle::builder(table.base_url().as_str())
                                .with_resolved_options(table.hudi_options())
                                .with_data_schema(schema.clone())
                                .with_instant_time(&instant)
                                .with_partition_path(folder)
                                .with_file_id(format!("group-{hour}"))
                                .with_write_token("0-1-0")
                                .with_task_partition_id(0)
                                .build()
                                .unwrap();
                            let own = format!("only{hour}");
                            let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "k1", own.as_str(), "z"]));
                            let prefix = if two_columns { "id:" } else { "" };
                            let meta_keys: ArrayRef = Arc::new(StringArray::from_iter_values(["a", "k1", own.as_str(), "z"].map(|k| format!("{prefix}{k}"))));
                            let micros = hour * 3_600_000_000 + 500_000;
                            for k in ["a", "k1", own.as_str(), "z"] {
                                rows.push((k.to_string(), micros, hour));
                            }
                            let ts: ArrayRef =
                                Arc::new(TimestampMicrosecondArray::from(vec![micros; 4]).with_timezone("UTC"));
                            let mut columns = vec![("_hoodie_record_key", meta_keys), ("id", keys), ("ts", ts)];
                            if two_columns {
                                columns.push(("region", Arc::new(StringArray::from(vec!["us"; 4])) as ArrayRef));
                            }
                            handle.create_marker().await.unwrap();
                            handle.write(&RecordBatch::try_from_iter(columns).unwrap()).await.unwrap();
                            let status = handle.close().await.unwrap();
                            table.commit(&instant, vec![status], &schema, &CommitOptions::default()).await.unwrap();
                        }
                        // Staged writes need copy-on-write; the type changes only for the read.
                        if kind == "mor" {
                            let file = dir.path().join(".hoodie/hoodie.properties");
                            let text = std::fs::read_to_string(&file).unwrap();
                            assert!(text.contains("COPY_ON_WRITE"));
                            std::fs::write(&file, text.replace("COPY_ON_WRITE", "MERGE_ON_READ")).unwrap();
                        }
                        let table = Table::new(path).await.unwrap();
                        assert_eq!(table.is_mor(), kind == "mor");
                        let (mut shown, before) = (0, (queries, fewer, more, failed));
                        let keys: [Option<(&str, &str)>; 5] =
                            [None, Some(("=", "k1")), Some(("=", "only9")), Some(("IN", "k1,only12")), Some(("=", "none"))];
                        for key in keys {
                            for hour in [8i64, 9, 10, 12, 13] {
                                for (op, half) in [(">", false), ("<", false), (">=", true), ("=", true), ("!=", true)] {
                                    let text = format!("1970-01-01T{hour:02}:00:00{}Z", if half { ".500" } else { "" });
                                    let limit = hour * 3_600_000_000 + if half { 500_000 } else { 0 };
                                    let mut f: Vec<(&str, &str, &str)> = vec![("ts", op, &text)];
                                    if let Some((o, v)) = key {
                                        f.push(("id", o, v));
                                    }
                                    if two_columns {
                                        f.push(("region", "=", "us"));
                                    }
                                    let mut want: Vec<String> = rows
                                        .iter()
                                        .filter(|(k, _, _)| key.is_none_or(|(_, v)| v.split(',').any(|x| x == k)))
                                        .filter(|(_, m, _)| match op {
                                            ">" => *m > limit,
                                            "<" => *m < limit,
                                            ">=" => *m >= limit,
                                            "=" => *m == limit,
                                            _ => *m != limit,
                                        })
                                        .map(|(k, m, _)| format!("{k}@{m}"))
                                        .collect();
                                    want.sort();
                                    let options = ReadOptions::new().with_filters(f.iter().copied()).unwrap();
                                    let streamed = async {
                                        table.read_stream(&options).await?.try_collect::<Vec<_>>().await
                                    }
                                    .await;
                                    for (way, got) in [("read", table.read(&options).await), ("stream", streamed)] {
                                        queries += 1;
                                        let got = match got {
                                            Ok(b) => ids(&b),
                                            Err(e) => {
                                                failed += 1;
                                                if failed <= 5 { println!("P9 ERR {kind} {way} {f:?} {e}"); }
                                                continue;
                                            }
                                        };
                                        if got != want {
                                            if got.len() < want.len() { fewer += 1 } else { more += 1 }
                                            if shown < 4 { shown += 1;
                                                println!("P9 DIFF {kind} {way} fraction={fraction} two={two_columns} shift={shift} order={order:?} {f:?} got={got:?} want={want:?}");
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        println!("P9 CASE {kind} fraction={fraction} two={two_columns} shift={shift} order={order:?} queries={} fewer={} more={} failed={}", queries - before.0, fewer - before.1, more - before.2, failed - before.3);
                        let one = ReadOptions::new().with_filters([("id", "=", "k1")]).unwrap();
                        let slices = table.get_file_slices(&one).await.unwrap().len();
                        if slices != 1 { println!("P9 SLICES {kind} key-only lookup plans {slices}"); }
                    }
                }
            }
        }
    }
    println!("P9 TOTAL queries={queries} fewer={fewer} more={more} failed={failed}");
}
