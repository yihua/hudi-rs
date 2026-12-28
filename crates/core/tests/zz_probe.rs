use std::sync::Arc;
use arrow_array::{Float32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::Table;

type R<'a> = (&'a str, &'a str, i64, f64);

fn batch(rows: &[R]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("part", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("value", DataType::Float64, true),
        Field::new("f32", DataType::Float32, true),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
        Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
        Arc::new(Float32Array::from(rows.iter().map(|r| r.3 as f32).collect::<Vec<_>>())),
    ]).unwrap()
}

#[tokio::test]
async fn write_1022() {
    let base = std::env::var("OUT_1022").unwrap();
    let nan = f64::NAN;
    let nnan = f64::from_bits(0xfff8_0000_0000_0000);
    for (name, kind, partitioned) in [
        ("cow", TableTypeValue::CopyOnWrite, true),
        ("mor", TableTypeValue::MergeOnRead, true),
        ("flat-cow", TableTypeValue::CopyOnWrite, false),
        ("flat-mor", TableTypeValue::MergeOnRead, false),
    ] {
        let path = format!("{base}/{name}");
        std::fs::create_dir_all(&path).unwrap();
        let mut b = Table::create(&path).with_table_name("t").with_table_type(kind)
            .with_record_key_fields(["id"]).with_ordering_fields(["ts"])
            .with_column_stats_enabled(true);
        if partitioned { b = b.with_partition_fields(["part"]).with_partition_stats_enabled(true); }
        let mut t = b.create().await.unwrap();
        let appends: Vec<Vec<R>> = vec![
            vec![("a", "sf", 1, 0.0), ("aa", "sf", 1, 3.0)],
            vec![("b", "sf", 1, 1.0), ("d", "sf", 1, 10.0), ("n", "sf", 1, nan)],
            vec![("z", "sf", 1, nan)],
            vec![("e", "ny", 1, 2.0), ("en", "ny", 1, nan)],
            vec![("f", "la", 1, nan), ("fa", "la", 1, nan)],
            vec![("g", "sd", 1, 4.0), ("gn", "sd", 1, nnan)],
            vec![("h", "tx", 1, 1.0), ("ha", "tx", 1, 6.0)],
        ];
        for rows in appends { t.append([batch(&rows)]).await.unwrap(); }
        t.upsert([batch(&[("h", "tx", 2, nan), ("e", "ny", 2, 20.0)])]).await.unwrap();
        println!("WROTE {path}");
    }
}

/// Seconds to append 2 million rows with 20 float columns, best of 3.
#[tokio::test]
#[ignore]
async fn cost_1022() {
    const ROWS: usize = 2_000_000;
    let mut fields = vec![Field::new("id", DataType::Int64, false)];
    let mut cols: Vec<arrow_array::ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..ROWS as i64))];
    for c in 0..20 {
        fields.push(Field::new(format!("f{c}"), DataType::Float64, true));
        cols.push(Arc::new(Float64Array::from_iter_values((0..ROWS).map(|i| ((i * 7919 + c) % 100_003) as f64 * 0.5))));
    }
    let b = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    for stats in [true, false] {
        let mut best = f64::MAX;
        for _ in 0..3 {
            let dir = tempfile::tempdir().unwrap();
            let mut t = Table::create(dir.path().to_str().unwrap()).with_table_name("t")
                .with_record_key_fields(["id"]).with_column_stats_enabled(stats).create().await.unwrap();
            let start = std::time::Instant::now();
            t.append([b.clone()]).await.unwrap();
            best = best.min(start.elapsed().as_secs_f64());
        }
        println!("COST column stats {stats}: {best:.2} s");
    }
}
