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

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[tokio::test]
async fn write_1022() {
    let base = std::env::var("OUT_1022").unwrap();
    let nan = f64::NAN;
    let nnan = f64::from_bits(0xfff8_0000_0000_0000);
    let first: Vec<Vec<R>> = vec![
        vec![("a", "sf", 1, 0.0), ("aa", "sf", 1, 3.0)],
        vec![("b", "sf", 1, 1.0), ("d", "sf", 1, 10.0), ("n", "sf", 1, nan)],
        vec![("z", "sf", 1, nan)],
        vec![("e", "ny", 1, 2.0), ("en", "ny", 1, nan)],
        vec![("f", "la", 1, nan), ("fa", "la", 1, nan)],
        vec![("g", "sd", 1, 4.0), ("gn", "sd", 1, nnan)],
        vec![("h", "tx", 1, 1.0), ("ha", "tx", 1, 6.0)],
        vec![("h", "tx", 2, nan), ("e", "ny", 2, 20.0)],
    ];
    // No file mixes NaN with other values: the all-NaN file comes last in mx, first in my.
    let second: Vec<Vec<R>> = vec![
        vec![("p", "mx", 1, 1.0), ("pa", "mx", 1, 2.0)],
        vec![("q", "mx", 1, nan)],
        vec![("r", "my", 1, nan)],
        vec![("s", "my", 1, 1.0), ("sa", "my", 1, 2.0)],
        vec![("pa", "mx", 2, 3.0)],
    ];
    for (name, kind, partitioned, commits) in [
        ("cow", TableTypeValue::CopyOnWrite, true, &first),
        ("mor", TableTypeValue::MergeOnRead, true, &first),
        ("flat-cow", TableTypeValue::CopyOnWrite, false, &first),
        ("flat-mor", TableTypeValue::MergeOnRead, false, &first),
        ("x-cow", TableTypeValue::CopyOnWrite, true, &second),
        ("x-mor", TableTypeValue::MergeOnRead, true, &second),
        ("noidx-cow", TableTypeValue::CopyOnWrite, true, &first),
        ("noidx-mor", TableTypeValue::MergeOnRead, true, &first),
    ] {
        let path = format!("{base}/{name}");
        std::fs::create_dir_all(&path).unwrap();
        let mut b = Table::create(&path).with_table_name("t").with_table_type(kind)
            .with_record_key_fields(["id"]).with_ordering_fields(["ts"])
            .with_column_stats_enabled(true);
        if partitioned { b = b.with_partition_fields(["part"]).with_partition_stats_enabled(!name.starts_with("noidx")); }
        let mut t = b.create().await.unwrap();
        let (last, appends) = commits.split_last().unwrap();
        for rows in appends { t.append([batch(rows)]).await.unwrap(); }
        t.upsert([batch(last)]).await.unwrap();
        println!("WROTE {path}");
        if name.ends_with("mor") {
            let compacted = format!("{path}-compacted");
            copy_dir(std::path::Path::new(&path), std::path::Path::new(&compacted));
            let result = Table::new(&compacted).await.unwrap().compact().await.unwrap();
            assert!(result.requested_time.is_some());
            println!("WROTE {compacted}");
        }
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
        for _ in 0..2 {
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
