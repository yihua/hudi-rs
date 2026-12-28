use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::table::Table;

fn doubles(rows: usize) -> RecordBatch {
    let mut fields = vec![Field::new("id", DataType::Int64, false)];
    let mut cols: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))];
    for c in 0..20 {
        fields.push(Field::new(format!("f{c}"), DataType::Float64, true));
        cols.push(Arc::new(Float64Array::from_iter_values((0..rows).map(|i| ((i * 7919 + c) % 100_003) as f64 * 0.5))));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
}

/// Rows of `width` bytes of text that does not repeat.
fn wide(from: usize, rows: usize, width: usize) -> RecordBatch {
    let text = (from..from + rows).map(|i| {
        let mut x = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut s = String::with_capacity(width + 16);
        while s.len() < width {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            s.push_str(&format!("{x:016x}"));
        }
        s
    });
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("payload", DataType::Utf8, true)]);
    RecordBatch::try_new(Arc::new(schema), vec![
        Arc::new(Int64Array::from_iter_values(from as i64..(from + rows) as i64)),
        Arc::new(StringArray::from_iter_values(text)),
    ]).unwrap()
}

async fn table(dir: &tempfile::TempDir, options: &[(&str, String)]) -> Table {
    let mut b = Table::create(dir.path().to_str().unwrap()).with_table_name("t").with_record_key_fields(["id"]);
    for (k, v) in options {
        b = b.with_option(k, v.clone());
    }
    b.create().await.unwrap()
}

async fn append_time(label: &str, batch: &RecordBatch) {
    let mut best = f64::MAX;
    for _ in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let mut t = table(&dir, &[]).await;
        let start = Instant::now();
        t.append([batch.clone()]).await.unwrap();
        best = best.min(start.elapsed().as_secs_f64());
    }
    println!("COST {label}: {best:.3} s");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn cost_1522() {
    append_time("append 2M rows of 20 doubles", &doubles(2_000_000)).await;
    append_time("append 150k rows of 4 KB", &wide(0, 150_000, 4096)).await;
    let (stored, changed) = (wide(0, 8_000, 4096), wide(4_000, 4_000, 4096));
    let mut best = f64::MAX;
    for _ in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let mut t = table(&dir, &[]).await;
        t.append([stored.clone()]).await.unwrap();
        let start = Instant::now();
        t.upsert([changed.clone()]).await.unwrap();
        best = best.min(start.elapsed().as_secs_f64());
    }
    println!("COST upsert 4k of 8k rows of 4 KB: {best:.3} s");
}

/// The block sizes at which a full file of 2 KB rows can still be written.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn limit_1522() {
    let batch = wide(0, 122_880, std::env::var("WIDTH").unwrap().parse().unwrap());
    let only: i64 = std::env::var("BLOCK").unwrap().parse().unwrap();
    for block in [only] {
        let dir = tempfile::tempdir().unwrap();
        let mut t = table(&dir, &[("hoodie.parquet.block.size", block.to_string())]).await;
        let result = match t.append([batch.clone()]).await {
            Ok(_) => "ok".to_string(),
            Err(e) => format!("error {e}"),
        };
        println!("LIMIT block {block}: {result}");
    }
}
