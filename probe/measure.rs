/// Throwaway: requests and serial round trips per commit, by whether the root file is there.
#[tokio::test]
async fn measure_root_file_states() {
    use crate::write::{CommitOptions, CreateHandle, WriteOperationType, WriteStatus};
    for metadata in [true, false] {
        for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
            let verbs: &[&str] = if table_type == TableTypeValue::MergeOnRead {
                &["append", "upsert", "delete", "compaction"]
            } else {
                &["append", "upsert", "delete", "staged commit"]
            };
            for verb in verbs.iter().copied() {
                for state in ["open, file there", "reopened, file there", "reopened, file missing"] {
                    let staged = verb == "staged commit";
                    let pending: std::cell::RefCell<Option<(String, WriteStatus, arrow_schema::SchemaRef)>> = Default::default();
                    let ((), requests) = requests_on(
                        async |dir| {
                            let mut table = Table::create(dir.to_str().unwrap())
                                .with_table_name("t")
                                .with_table_type(table_type.clone())
                                .with_record_key_fields(["id"])
                                .with_ordering_fields(["ts"])
                                .with_metadata_table_enabled(metadata)
                                .with_record_index_enabled(metadata && !staged)
                                .with_column_stats_enabled(metadata)
                                .create()
                                .await
                                .unwrap();
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            table.append([two_city_batch(0..100, 1)]).await.unwrap();
                            table.upsert([two_city_batch(90..110, 2)]).await.unwrap();
                            if state != "open, file there" {
                                if state == "reopened, file missing" {
                                    let _ = std::fs::remove_file(dir.join(".hoodie_partition_metadata"));
                                }
                                table = Table::new(dir.to_str().unwrap()).await.unwrap();
                            }
                            if staged {
                                let batch = two_city_batch(200..210, 3);
                                let schema = batch.schema();
                                let mut columns: Vec<(&str, ArrayRef)> = vec![("_hoodie_record_key", batch.column_by_name("id").unwrap().clone())];
                                columns.extend(schema.fields().iter().map(|f| f.name().as_str()).zip(batch.columns().iter().cloned()));
                                let rows = RecordBatch::try_from_iter(columns).unwrap();
                                let instant = table.start_commit(WriteOperationType::Insert).await.unwrap();
                                let mut handle = CreateHandle::builder(table.base_url().as_str())
                                    .with_resolved_options(table.hudi_options())
                                    .with_data_schema(schema.clone())
                                    .with_instant_time(&instant)
                                    .with_partition_path("")
                                    .with_file_id("group-staged")
                                    .with_write_token("0-1-0")
                                    .with_task_partition_id(0)
                                    .build()
                                    .unwrap();
                                handle.create_marker().await.unwrap();
                                handle.write(&rows).await.unwrap();
                                let status = handle.close().await.unwrap();
                                *pending.borrow_mut() = Some((instant, status, schema));
                            }
                            table
                        },
                        async |table| {
                            match verb {
                                "append" => drop(table.append([two_city_batch(200..210, 3)]).await.unwrap()),
                                "upsert" => drop(table.upsert([two_city_batch(100..115, 3)]).await.unwrap()),
                                "delete" => drop(
                                    table
                                        .delete_keys(ids(50..60).into_iter().map(|record_key| HoodieKey { record_key, partition_path: String::new() }))
                                        .await
                                        .unwrap(),
                                ),
                                "compaction" => assert!(table.compact().await.unwrap().requested_time.is_some()),
                                _ => {
                                    let (instant, status, schema) = pending.borrow_mut().take().unwrap();
                                    drop(table.commit(&instant, vec![status], &schema, &CommitOptions::default()).await.unwrap());
                                }
                            }
                        },
                    )
                    .await;
                    println!("MEASURE metadata={metadata} {table_type:?} {verb} ({state}): {} requests, {} round trips", requests.len(), serial_round_trips(&requests));
                }
            }
        }
    }
}
