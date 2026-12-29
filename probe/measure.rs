
/// Throwaway: requests and serial round trips per commit.
#[tokio::test]
async fn measure_round_trips() {
    for partitioned in [false, true] {
        for metadata in [true, false] {
            for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
                for (reopened, verb) in [(false, "first append"), (false, "append"), (false, "upsert"), (false, "delete"), (true, "append"), (true, "upsert"), (true, "delete")] {
                    let ((), requests) = requests_on(
                        async |dir| {
                            let fields: &[&str] = if partitioned { &["city"] } else { &[] };
                            let mut table = Table::create(dir.to_str().unwrap())
                                .with_table_name("t")
                                .with_table_type(table_type.clone())
                                .with_record_key_fields(["id"])
                                .with_partition_fields(fields.iter().copied())
                                .with_ordering_fields(["ts"])
                                .with_metadata_table_enabled(metadata)
                                .with_record_index_enabled(metadata)
                                .with_column_stats_enabled(metadata)
                                .with_partition_stats_enabled(metadata)
                                .create()
                                .await
                                .unwrap();
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            if verb != "first append" {
                                table.append([two_city_batch(0..100, 1)]).await.unwrap();
                                table.upsert([two_city_batch(90..110, 2)]).await.unwrap();
                            }
                            if reopened {
                                table = Table::new(dir.to_str().unwrap()).await.unwrap();
                            }
                            table
                        },
                        async |table| {
                            match verb {
                                "first append" => table.append([two_city_batch(0..100, 1)]).await,
                                "append" => table.append([two_city_batch(200..210, 3)]).await,
                                "upsert" => table.upsert([two_city_batch(100..115, 3)]).await,
                                _ => {
                                    table
                                        .delete_keys((50..60).zip(ids(50..60)).map(
                                            |(i, record_key)| HoodieKey {
                                                record_key,
                                                partition_path: if partitioned {
                                                    format!("city={}", city(i))
                                                } else {
                                                    String::new()
                                                },
                                            },
                                        ))
                                        .await
                                }
                            }
                            .unwrap();
                        },
                    )
                    .await;
                    println!(
                        "MEASURE partitioned={partitioned} metadata={metadata} {table_type:?} {}{verb}: {} requests, {} round trips",
                        if reopened { "reopened " } else { "" },
                        requests.len(),
                        serial_round_trips(&requests)
                    );
                }
            }
        }
    }
}
