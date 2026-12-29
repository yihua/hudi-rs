use arrow_cast::display::array_value_to_string;
use futures::TryStreamExt;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::dropped_partition_columns_table;
use std::collections::BTreeMap;

fn show(r: Result<Vec<arrow_array::RecordBatch>, hudi_core::error::CoreError>) -> String {
    match r {
        Err(e) => format!("ERROR {}", e.to_string().chars().take(200).collect::<String>()),
        Ok(batches) => {
            let mut rows: BTreeMap<String, usize> = BTreeMap::new();
            for b in &batches {
                for i in 0..b.num_rows() {
                    let row = b.columns().iter().zip(b.schema().fields())
                        .filter(|(_, f)| !f.name().starts_with("_hoodie"))
                        .map(|(c, f)| format!("{}={}", f.name(), if c.is_null(i) { "null".into() } else { array_value_to_string(c, i).unwrap() }))
                        .collect::<Vec<_>>().join(",");
                    *rows.entry(row).or_default() += 1;
                }
            }
            format!("{} rows {rows:?}", batches.iter().map(|b| b.num_rows()).sum::<usize>())
        }
    }
}

#[tokio::test]
async fn zz_1623() {
    for (name, column) in [("cow", "yr"), ("mor", "yr"), ("tslog", "ts_str")] {
        let path = dropped_partition_columns_table(name);
        for merge in ["payload_combine", "skip_merge"] {
            for reader in ["1", "2"] {
                for ro in ["false", "true"] {
                    let options = [("hoodie.read.file.group.reader.version", reader), ("hoodie.datasource.merge.type", merge), ("hoodie.read.use.read_optimized.mode", ro)];
                    let table = match Table::new_with_options(path.to_str().unwrap(), options).await {
                        Ok(t) => t,
                        Err(e) => { println!("REPRO1623 {name} open failed {e}"); continue }
                    };
                    let all = table.read(&ReadOptions::new()).await;
                    let value = all.as_ref().ok().and_then(|bs| bs.iter().find(|b| b.num_rows() > 0)
                        .and_then(|b| b.column_by_name(column).map(|c| array_value_to_string(c, 0).unwrap()))).unwrap_or_default();
                    let head = format!("REPRO1623 {name} | {merge} | reader {reader} | read_optimized {ro}");
                    println!("{head} | every column | read: {}", show(all));
                    for (what, projection, filtered) in [
                        ("partition only", vec![column], false), ("id and partition", vec!["id", column], false),
                        ("id", vec!["id"], false), ("no columns", vec![], false),
                        ("partition only, filter on it", vec![column], true), ("id, filter on partition", vec!["id"], true),
                    ] {
                        let mut o = ReadOptions::new().with_projection(projection);
                        if filtered { o = o.with_filters([(column, "=", value.as_str())]).unwrap(); }
                        let stream = match table.read_stream(&o).await { Ok(s) => show(s.try_collect().await), Err(e) => format!("ERROR {e}") };
                        let read = show(table.read(&o).await);
                        println!("{head} | {what}{} | read: {read} | stream: {}", if filtered { format!(" ({value})") } else { String::new() }, if stream == read { "same".into() } else { stream });
                    }
                }
            }
        }
    }
}
