use arrow_cast::display::array_value_to_string;
use hudi_core::table::{ReadOptions, Table};
const V1: (&str, &str) = ("hoodie.read.file.group.reader.version", "1");
const V2: (&str, &str) = ("hoodie.read.file.group.reader.version", "2");
async fn rows(dir: &str, o: (&str, &str)) -> String {
    let t = match Table::new_with_options(dir, [o]).await { Ok(t) => t, Err(e) => return format!("open error {e}") };
    match t.read(&ReadOptions::new()).await {
        Err(e) => format!("error {}", e.to_string().chars().take(260).collect::<String>()),
        Ok(bs) => { let mut out: Vec<String> = bs.iter().flat_map(|x| (0..x.num_rows()).map(|i| ["id", "d"].iter()
            .map(|c| { let a = x.column_by_name(c).unwrap(); if a.is_null(i) { "null".into() } else { array_value_to_string(a, i).unwrap() } }).collect::<Vec<_>>().join("|")).collect::<Vec<_>>()).collect(); out.sort(); format!("{out:?}") }
    }
}
#[tokio::test]
async fn zz_nn() {
    let base = std::env::var("TABLES").unwrap();
    let mut names: Vec<_> = std::fs::read_dir(&base).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    for n in names {
        let dir = format!("{base}/{n}");
        let t = Table::new(&dir).await.unwrap();
        let f = t.get_schema().await.map(|s| s.field_with_name("d").map(|f| format!("{} {}", f.data_type(), if f.is_nullable() { "nullable" } else { "NOT NULL" })).unwrap()).unwrap_or_else(|e| format!("schema error {e}"));
        println!("P23 {n} | d {f} | reader 2 {} | reader 1 {}", rows(&dir, V2).await, rows(&dir, V1).await);
        for what in ["id = 'b'", "id = 'a'"] {
            let tmp = tempfile::tempdir().unwrap();
            let copy = format!("{}/t", tmp.path().to_str().unwrap());
            assert!(std::process::Command::new("cp").args(["-r", &dir, &copy]).status().unwrap().success());
            let mut c = Table::new(&copy).await.unwrap();
            let r = c.delete(what).await.map(|_| "ok".to_string()).unwrap_or_else(|e| format!("error {}", e.to_string().chars().take(220).collect::<String>()));
            println!("P23 {n} | delete {what}: {r} | then reader 2 {}", rows(&copy, V2).await);
        }
    }
}
