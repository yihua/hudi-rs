use arrow_array::{Array, ArrayRef, Decimal128Array, Int32Array, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use hudi_core::table::{ReadOptions, Table};
use std::sync::Arc;
fn short(e: impl std::fmt::Display) -> String { format!("ERROR {}", e.to_string().chars().take(150).collect::<String>()) }
async fn look(dir: &str) -> String {
    let t = match Table::new(dir).await { Ok(t) => t, Err(e) => return short(e) };
    let s = match t.get_schema().await { Ok(s) => s, Err(e) => return short(e) };
    let d = if s.field_with_name("d").unwrap().is_nullable() { "nullable" } else { "required" };
    match t.read(&ReadOptions::new()).await {
        Err(e) => format!("schema {d}, read {}", short(e)),
        Ok(bs) => {
            let mut out: Vec<String> = bs.iter().flat_map(|x| (0..x.num_rows()).map(|i| ["id", "d"].iter().map(|c| { let a = x.column_by_name(c).unwrap(); if a.is_null(i) { "null".into() } else { array_value_to_string(a, i).unwrap() } }).collect::<Vec<_>>().join("|")).collect::<Vec<_>>()).collect();
            out.sort();
            let mut n: Vec<&str> = bs.iter().map(|b| if b.schema().field_with_name("d").unwrap().is_nullable() { "nullable" } else { "required" }).collect(); n.sort();
            let joined = match t.get_read_schema(&ReadOptions::new()).await { Ok(s) => arrow_select::concat::concat_batches(&Arc::new(s), &bs).map(|b| format!("{} rows", b.num_rows())).unwrap_or_else(short), Err(e) => short(e) };
            format!("schema {d}, read {out:?}, d in batches {n:?}, joined under the read schema: {joined}")
        }
    }
}
async fn row(t: &Table, id: &str, d: i128, v: i32) -> Result<RecordBatch, String> {
    let s = t.get_schema().await.map_err(|e| e.to_string())?;
    let mut fields = vec![]; let mut cols: Vec<ArrayRef> = vec![];
    for f in s.fields().iter().filter(|f| ["id", "d", "v"].contains(&f.name().as_str())) {
        let a: ArrayRef = match f.name().as_str() { "id" => Arc::new(StringArray::from(vec![id])), "d" => Arc::new(Decimal128Array::from(vec![d]).with_precision_and_scale(3, 2).unwrap()), _ => Arc::new(Int32Array::from(vec![v])) };
        cols.push(arrow_cast::cast(&a, f.data_type()).map_err(|e| e.to_string())?); fields.push(f.clone());
    }
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), cols).map_err(|e| e.to_string())
}
#[tokio::test]
async fn zz_b() {
    let base = std::env::var("TABLES").unwrap();
    let mut names: Vec<_> = std::fs::read_dir(&base).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    for n in names {
        let dir = format!("{base}/{n}");
        println!("P24 {n} | columns {:?}", Table::new(&dir).await.unwrap().get_schema().await.unwrap().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>());
        println!("P24 {n} | as Spark left it | {}", look(&dir).await);
        for what in ["delete b", "delete a", "update b", "append c", "update b, compact"] {
            if what.ends_with("compact") && !n.contains("mor") { continue; }
            let tmp = tempfile::tempdir().unwrap();
            let copy = format!("{}/t", tmp.path().to_str().unwrap());
            assert!(std::process::Command::new("cp").args(["-r", &dir, &copy]).status().unwrap().success());
            let mut t = Table::new(&copy).await.unwrap();
            let r = match what {
                "delete b" => t.delete("id = 'b'").await.map(|_| ()),
                "delete a" => t.delete("id = 'a'").await.map(|_| ()),
                "append c" => { let b = row(&t, "c", 700, 1).await.unwrap(); t.append([b]).await.map(|_| ()) }
                _ => { let b = row(&t, "b", 300, 5).await.unwrap(); t.upsert([b]).await.map(|_| ()) }
            };
            let mut r = r.map(|_| "ok".to_string()).unwrap_or_else(short);
            if what.ends_with("compact") { let mut t = Table::new(&copy).await.unwrap(); r = format!("{r}, compact {}", t.compact().await.map(|_| "ok".to_string()).unwrap_or_else(short)); }
            println!("P24 {n} | {what}: {r} | {}", look(&copy).await);
        }
    }
}
