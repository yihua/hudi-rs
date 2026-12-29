use apache_avro::types::Value;
use hudi_core::{
    config::HudiConfigs,
    file_group::log_file::{log_block::*, reader::LogFileReader, writer::LogFileWriter},
    storage::Storage,
    timeline::InstantRange,
};
use std::{collections::HashMap, sync::{Arc, Mutex}};

static LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());
struct Capture;
impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata) -> bool { true }
    fn log(&self, r: &log::Record) { if r.level() <= log::Level::Warn { LOGS.lock().unwrap().push(r.args().to_string()); } }
    fn flush(&self) {}
}
const MICROS: &str = r#"{"type":"long","logicalType":"timestamp-micros"}"#;
const MILLIS: &str = r#"{"type":"long","logicalType":"timestamp-millis"}"#;
const LOCAL: &str = r#"{"type":"long","logicalType":"local-timestamp-micros"}"#;
const TEXT: &str = r#""string""#;

struct S<'a> { t: &'a str, m: &'a str, k: &'a str, nk: &'a str, at: &'a str, item: &'a str, value: &'a str, extra: bool }
fn json(s: &S) -> String {
    let S { t, m, k, nk, at, item, value, extra } = s;
    let extra = if *extra { r#",{"name":"extra","type":["null","string"],"default":null}"# } else { "" };
    format!(r#"{{"type":"record","name":"r","fields":[{{"name":"id","type":"int"}},{{"name":"t","type":{t}}},{{"name":"m","type":{m}}},{{"name":"o","type":["null",{t}],"default":null}},
    {{"name":"k","type":{k}}},{{"name":"s","type":["null",{{"type":"record","name":"s1","fields":[{{"name":"at","type":{at}}},{{"name":"nk","type":{nk}}}]}}],"default":null}},
    {{"name":"a","type":{{"type":"array","items":{item}}}}},{{"name":"p","type":{{"type":"map","values":{value}}}}}{extra}]}}"#)
}
const K: &str = r#"{"type":"enum","name":"K","symbols":["A","B"]}"#;
const NK: &str = r#"{"type":"enum","name":"NK","symbols":["C","D"]}"#;
fn base<'a>() -> S<'a> { S { t: MICROS, m: MILLIS, k: K, nk: NK, at: MICROS, item: MICROS, value: MICROS, extra: false } }

async fn read(label: &str, writer: &str, records: Vec<Value>, reader: Option<String>) {
    let schema = apache_avro::Schema::parse_str(writer).unwrap();
    let mut content = Vec::new();
    content.extend(3u32.to_be_bytes());
    content.extend((records.len() as u32).to_be_bytes());
    for r in records { let b = apache_avro::to_avro_datum(&schema, r).unwrap(); content.extend((b.len() as u32).to_be_bytes()); content.extend(b); }
    let block = LogFileWriter::write_log_block(BlockType::AvroData, HashMap::from([(BlockMetadataKey::InstantTime, "20250101000000000".to_string()), (BlockMetadataKey::Schema, writer.to_string())]), &content);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("log"), block).unwrap();
    let configs = Arc::new(HudiConfigs::new([("hoodie.base.path", dir.path().to_str().unwrap())]));
    let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
    LOGS.lock().unwrap().clear();
    let got = LogFileReader::new(configs, storage, "log").await.unwrap().with_reader_schema(reader).read_all_blocks(&InstantRange::up_to("20260101000000000", "utc")).await;
    let text = match got { Err(e) => format!("ERROR {e}"), Ok(b) => format!("{:?}", b[0].content) };
    println!("CMP {label}: {}", text.split_whitespace().collect::<Vec<_>>().join(" "));
    for l in LOGS.lock().unwrap().iter() { println!("WARN {label}: {}", l.split_whitespace().collect::<Vec<_>>().join(" ")); }
}

#[tokio::test]
async fn compare() {
    log::set_boxed_logger(Box::new(Capture)).unwrap();
    log::set_max_level(log::LevelFilter::Warn);
    // Milliseconds stored under a microseconds label, and a value before 1970.
    let records = || [1_704_110_400_123i64, -1_501].into_iter().map(|v| {
        let us = || Value::TimestampMicros(v);
        let s = if v > 0 { Value::Union(1, Box::new(Value::Record(vec![("at".into(), us()), ("nk".into(), Value::Enum(1, "D".into()))]))) } else { Value::Union(0, Box::new(Value::Null)) };
        let o = if v > 0 { Value::Union(1, Box::new(us())) } else { Value::Union(0, Box::new(Value::Null)) };
        Value::Record(vec![("id".into(), Value::Int(1)), ("t".into(), us()), ("m".into(), Value::TimestampMillis(v)), ("o".into(), o), ("k".into(), Value::Enum(0, "A".into())), ("s".into(), s),
            ("a".into(), Value::Array(vec![us(), us()])), ("p".into(), Value::Map([("x".to_string(), us())].into()))])
    }).collect::<Vec<_>>();
    let w = json(&base());
    let cases: Vec<(&str, S)> = vec![
        ("same schema", base()),
        ("added column", S { extra: true, ..base() }),
        ("mislabelled top level", S { t: MILLIS, ..base() }),
        ("mislabelled in struct", S { at: MILLIS, ..base() }),
        ("mislabelled in list", S { item: MILLIS, ..base() }),
        ("mislabelled in map", S { value: MILLIS, ..base() }),
        ("milliseconds to microseconds", S { m: MICROS, ..base() }),
        ("top level to text", S { t: TEXT, ..base() }),
        ("millis to text", S { m: TEXT, ..base() }),
        ("in struct to text", S { at: TEXT, ..base() }),
        ("in list to text", S { item: TEXT, ..base() }),
        ("in map to text", S { value: TEXT, ..base() }),
        ("to local time", S { t: LOCAL, ..base() }),
        ("in struct to local time", S { at: LOCAL, ..base() }),
        ("enum to text, added column", S { k: TEXT, extra: true, ..base() }),
        ("nested enum to text, added column", S { nk: TEXT, extra: true, ..base() }),
        ("to long, added column", S { t: r#""long""#, extra: true, ..base() }),
        ("to date", S { t: r#"{"type":"int","logicalType":"date"}"#, ..base() }),
    ];
    read("no reader schema", &w, records(), None).await;
    for (label, s) in &cases { read(label, &w, records(), Some(json(s))).await; }

    let variant = |typed: &str| format!(r#"{{"type":"record","name":"root","fields":[{{"name":"t","type":{MICROS}}},{{"name":"v","type":{{"type":"record","name":"v","logicalType":"variant","fields":[{{"name":"metadata","type":"bytes"}},{{"name":"value","type":["null","bytes"]}}{typed}]}}}}]}}"#);
    let typed = variant(&format!(r#",{{"name":"typed_value","type":["null",{MICROS}]}}"#));
    let record = Value::Record(vec![("t".into(), Value::TimestampMicros(7)), ("v".into(), Value::Record(vec![("metadata".into(), Value::Bytes(vec![1, 0, 0])), ("value".into(), Value::Union(0, Box::new(Value::Null))), ("typed_value".into(), Value::Union(1, Box::new(Value::TimestampMicros(1_704_110_400_000_001))))]))]);
    read("shredded variant holding a timestamp", &typed, vec![record], Some(variant(""))).await;
}
