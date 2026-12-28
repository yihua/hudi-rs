use std::sync::Arc;
use arrow_array::{Array, Float64Array, RecordBatch, StringArray, Int64Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table};
use hudi_datafusion::HudiDataSource;

fn ids(batches: &[RecordBatch]) -> String {
    let mut v: Vec<String> = batches.iter().flat_map(|b| {
        let c = arrow::compute::cast(b.column_by_name("id").unwrap(), &DataType::Utf8).unwrap();
        c.as_string::<i32>().iter().flatten().map(str::to_string).collect::<Vec<_>>()
    }).collect();
    v.sort(); v.join(" ")
}

#[tokio::test]
async fn floats_1717() {
    let who = std::env::var("WHO").unwrap();
    let nan = f64::NAN.abs();
    for (kind, by_float) in [(TableTypeValue::CopyOnWrite, false), (TableTypeValue::MergeOnRead, false)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let mut b = Table::create(&path).with_table_name("t").with_table_type(kind.clone()).with_record_key_fields(["id"]).with_ordering_fields(["ts"]);
        if by_float { b = b.with_partition_fields(["v"]); }
        let mut t = b.create().await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false), Field::new("ts", DataType::Int64, false), Field::new("v", DataType::Float64, false)]));
        let rows = |r: &[(&str, i64, f64)]| RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from_iter_values(r.iter().map(|x| x.0))), Arc::new(Int64Array::from_iter_values(r.iter().map(|x| x.1))), Arc::new(Float64Array::from_iter_values(r.iter().map(|x| x.2)))]).unwrap();
        t.append([rows(&[("minus1", 1, -1.0), ("negzero", 1, -0.0), ("zero", 1, 0.0), ("one", 1, 1.0), ("nan", 1, nan), ("negnan", 1, -nan)])]).await.unwrap();
        t.upsert([rows(&[("one", 2, 1.0)])]).await.unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(HudiDataSource::new(&path).await.unwrap())).unwrap();
        for (op, value) in [("<", "0"), ("<=", "0"), ("=", "0"), ("!=", "0"), (">=", "0"), (">", "0"), ("=", "NaN"), ("<", "NaN"), (">=", "NaN"), ("!=", "NaN"), ("IN", "0,1"), ("NOT IN", "0,1"), ("IN", "0,1,2,3"), ("NOT IN", "0,1,2,3")] {
            let table = Table::new(&path).await.unwrap();
            let rs = match table.read(&ReadOptions::new().with_filters([("v", op, value)]).unwrap()).await { Ok(x) => ids(&x), Err(e) => format!("ERROR {e}") };
            let lit = if value == "NaN" { "arrow_cast('NaN', 'Float64')" } else { "arrow_cast(0.0, 'Float64')" };
            let lit = if op.contains("IN") { format!("({})", value.split(',').map(|x| format!("arrow_cast({x}.0, 'Float64')")).collect::<Vec<_>>().join(", ")) } else { lit.to_string() };
            let q = format!("select id from t where v {op} {lit}");
            let df = match ctx.sql(&q).await { Ok(f) => match f.collect().await { Ok(x) => ids(&x), Err(e) => format!("ERROR {e}") }, Err(e) => format!("ERROR {e}") };
            println!("P1717 {who} {kind:?} by_v={by_float} v {op} {value} | hudi-rs: {rs} | datafusion: {df}");
        }
    }
}
