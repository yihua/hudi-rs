
#[tokio::test]
async fn test_read_optimized_table_option_skips_a_log_only_file_group() {
    use futures::TryStreamExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    fabricate_log_only_slice(&mut table, "city=sf", batch(&[("b", "sf", 1, 20)])).await;

    let table = Table::new_with_options(path, [("hoodie.read.use.read_optimized.mode", "true")])
        .await
        .unwrap();
    assert_eq!(rows(&table).await, 1);
    let batches: Vec<RecordBatch> = table
        .read_stream(&ReadOptions::new())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}
