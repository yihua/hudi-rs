// PR 1024: a staged write whose column type differs from the declared table column. Refused, stored exactly, or changed?
use arrow_array::*;
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use hudi_core::write::CreateHandle;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::sync::Arc;

async fn stage(input: ArrayRef, declared: DataType) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", declared, true)]));
    let mut h = CreateHandle::builder(dir.path().to_str().unwrap()).with_data_schema(schema).with_partition_path("p=1")
        .with_file_id("group-0").with_write_token("0-1-0").with_task_partition_id(5).with_instant_time("20261201000000001")
        .with_resolved_options([("hoodie.table.name", "test"), ("hoodie.table.type", "COPY_ON_WRITE"), ("hoodie.table.version", "9")])
        .build().map_err(|e| format!("build: {e}"))?;
    let rows = RecordBatch::try_from_iter([("_hoodie_record_key", Arc::new(StringArray::from(vec!["a"])) as ArrayRef), ("v", input)]).unwrap();
    let path = h.path().to_owned();
    h.write(&rows).await.map_err(|e| format!("write: {e}"))?;
    h.close().await.map_err(|e| format!("close: {e}"))?;
    let file = std::fs::File::open(dir.path().join(path)).unwrap();
    let b = ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap().next().unwrap().unwrap();
    let c = b.column_by_name("v").unwrap();
    Ok(format!("{} {}", c.data_type(), array_value_to_string(c, 0).unwrap()))
}

#[tokio::test]
async fn zz_cast() {
    let ts = DataType::Timestamp(TimeUnit::Microsecond, None);
    let cases: Vec<(&str, ArrayRef, DataType)> = vec![
        ("int64 7 into int64", Arc::new(Int64Array::from(vec![7])), DataType::Int64),
        ("float64 1.7 into int64", Arc::new(Float64Array::from(vec![1.7])), DataType::Int64),
        ("float64 -0.9 into int32", Arc::new(Float64Array::from(vec![-0.9])), DataType::Int32),
        ("float64 0.1 into float32", Arc::new(Float64Array::from(vec![0.1])), DataType::Float32),
        ("int64 2^53+1 into float64", Arc::new(Int64Array::from(vec![9007199254740993])), DataType::Float64),
        ("int64 2^40 into int32", Arc::new(Int64Array::from(vec![1i64 << 40])), DataType::Int32),
        ("int64 7 into boolean", Arc::new(Int64Array::from(vec![7])), DataType::Boolean),
        ("string '7' into int64", Arc::new(StringArray::from(vec!["7"])), DataType::Int64),
        ("string 'x' into int64", Arc::new(StringArray::from(vec!["x"])), DataType::Int64),
        ("int64 7 into string", Arc::new(Int64Array::from(vec![7])), DataType::Utf8),
        ("int64 1700000000 (seconds) into timestamp us", Arc::new(Int64Array::from(vec![1700000000])), ts.clone()),
        ("timestamp us into date32", Arc::new(TimestampMicrosecondArray::from(vec![1700000000123456])), DataType::Date32),
        ("timestamp us into timestamp ms", Arc::new(TimestampMicrosecondArray::from(vec![1700000000123456])), DataType::Timestamp(TimeUnit::Millisecond, None)),
        ("decimal(10,2) 1.25 into decimal(10,1)", Arc::new(Decimal128Array::from(vec![125i128]).with_precision_and_scale(10, 2).unwrap()), DataType::Decimal128(10, 1)),
        ("large string into string", Arc::new(LargeStringArray::from(vec!["t"])), DataType::Utf8),
        ("string view into string", Arc::new(StringViewArray::from(vec!["t"])), DataType::Utf8),
        ("binary not UTF-8 into string", Arc::new(BinaryArray::from_vec(vec![&[0xffu8, 0xfe][..]])), DataType::Utf8),
    ];
    for (name, input, declared) in cases {
        println!("REPRO {name}: {}", match stage(input, declared).await { Ok(v) => format!("STORED {v}"), Err(e) => format!("refused, {e}") });
    }
}
