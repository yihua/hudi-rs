
#[tokio::test]
async fn one_key_is_returned_twice() {
    let row = |ts: Option<f64>, deleted: bool, value: i64| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("ts", DataType::Float64, true),
            Field::new("value", DataType::Int64, true),
            Field::new("_hoodie_is_deleted", DataType::Boolean, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k"])),
                Arc::new(arrow::array::Float64Array::from(vec![ts])),
                Arc::new(Int64Array::from(vec![value])),
                Arc::new(BooleanArray::from(vec![deleted])),
            ],
        )
        .unwrap()
    };
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        for (ts, deleted, value) in [
            (Some(10.0), false, 1),
            (None, false, 2),
            (Some(5.0), true, 3),
            (Some(6.0), false, 4),
        ] {
            table.upsert([row(ts, deleted, value)]).await.unwrap();
            let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
            println!("{table_type:?}: step {value} {rows:?}");
        }
    }
}

fn row(city: &str, ts: arrow::array::ArrayRef, deleted: bool, value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("ts", ts.data_type().clone(), true),
        Field::new("value", DataType::Int64, true),
        Field::new("_hoodie_is_deleted", DataType::Boolean, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["k"])),
            Arc::new(StringArray::from(vec![city])),
            ts,
            Arc::new(Int64Array::from(vec![value])),
            Arc::new(BooleanArray::from(vec![deleted])),
        ],
    )
    .unwrap()
}

async fn new_table(dir: &tempfile::TempDir, table_type: TableTypeValue) -> Table {
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap()
}

#[tokio::test]
async fn deleted_row_comes_back() {
    let bigint = |v: Option<i64>| Arc::new(Int64Array::from(vec![v]));
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = new_table(&dir, table_type.clone()).await;
        table.upsert([row("sf", bigint(Some(10)), false, 1)]).await.unwrap();
        table.upsert([row("sf", bigint(None), true, 2)]).await.unwrap();
        let deleted = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
        table.upsert([row("sf", bigint(Some(5)), false, 3)]).await.unwrap();
        let written = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
        println!("{table_type:?}: after the delete {deleted:?}, after ts = 5 {written:?}");
    }
}

#[tokio::test]
async fn moved_row_is_missing_from_filtered_reads() {
    let string = |v: Option<&str>| Arc::new(StringArray::from(vec![v]));
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = new_table(&dir, table_type.clone()).await;
        table.upsert([row("sf", string(Some("2026-01-01")), false, 1)]).await.unwrap();
        table.upsert([row("nyc", string(None), false, 2)]).await.unwrap();
        let all = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
        println!("{table_type:?}: all {all:?}");
        for city in ["sf", "nyc"] {
            let options = ReadOptions::new().with_filters([("city", "=", city)]).unwrap();
            let rows = rows_by_id(&table.read(&options).await.unwrap());
            println!("{table_type:?}: city = {city} {rows:?}");
        }
    }
}
