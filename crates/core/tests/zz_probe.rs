use arrow_array::RecordBatch;
use hudi_core::table::{ReadOptions, Table};

fn ids(batches: &[RecordBatch]) -> String {
    let mut v = Vec::new();
    for b in batches {
        let c = b.column_by_name("id").unwrap();
        for r in 0..b.num_rows() {
            v.push(arrow::util::display::array_value_to_string(c, r).unwrap());
        }
    }
    v.sort();
    v.concat()
}

#[tokio::test]
async fn read_1680() {
    let base = &std::env::var("TABLES").unwrap();
    for w in ["UTC", "America_Los_Angeles"] {
        for t in ["sql_enc_false", "sql_enc_true", "df_enc_false_hive_true", "df_enc_true_hive_true"] {
            let mut line = format!("P6 {} {w} {t}", std::env::var("BUILD").unwrap());
            let table = match Table::new(&format!("{base}/{w}/{t}")).await {
                Ok(t) => t,
                Err(e) => { println!("{line} | open failed: {e}"); continue; }
            };
            for (op, value) in [("", ""), (">", "2024-01-01T10:00:00Z"), (">=", "2024-01-01T10:00:00.5Z"), ("=", "2024-01-01T12:00:00Z")] {
                let mut options = ReadOptions::new();
                if !op.is_empty() {
                    options = match options.with_filters([("ts", op, value)]) {
                        Ok(o) => o,
                        Err(e) => { line += &format!(" | {op} {value}: filter refused: {e}"); continue; }
                    };
                }
                line += &match table.read(&options).await {
                    Ok(b) => format!(" | {op} {value}: {}", ids(&b)),
                    Err(e) => format!(" | {op} {value}: ERROR {}", e.to_string().chars().take(140).collect::<String>()),
                };
            }
            println!("{line}");
        }
    }
}
