    /// Conversion to text must not depend on a time zone database.
    #[tokio::test]
    async fn test_reader_schema_converts_utc_timestamps_to_text() -> Result<()> {
        use crate::schema::resolver::avro_json_to_arrow_schema;
        use apache_avro::types::Value;
        use arrow_array::cast::AsArray;

        const TIMESTAMP: &str = r#"{"type":"long","logicalType":"timestamp-micros"}"#;
        const TEXT: &str = r#""string""#;
        let schema = |top: &str, nested: &str| {
            format!(
                r#"{{"type":"record","name":"r","fields":[{{"name":"top","type":{top}}},
                {{"name":"event","type":{{"type":"record","name":"e","fields":[
                {{"name":"at","type":{nested}}}]}}}}]}}"#
            )
        };

        let writer = schema(TIMESTAMP, TIMESTAMP);
        let at = Value::TimestampMicros(1_704_110_400_000_001);
        let event = Value::Record(vec![("at".into(), at.clone())]);
        let record = Value::Record(vec![("top".into(), at), ("event".into(), event)]);
        let body = apache_avro::to_avro_datum(&AvroSchema::parse_str(&writer)?, record)?;
        let mut content = Vec::new();
        for word in [3, 1, body.len() as u32] {
            content.extend(word.to_be_bytes());
        }
        content.extend(body);
        let block = LogFileWriter::write_log_block(
            BlockType::AvroData,
            HashMap::from([
                (BlockMetadataKey::InstantTime, "20250101000000000".into()),
                (BlockMetadataKey::Schema, writer),
            ]),
            &content,
        );
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("log"), block).unwrap();

        let mut read = Vec::new();
        for reader_schema in [schema(TEXT, TIMESTAMP), schema(TIMESTAMP, TEXT)] {
            let expected = avro_json_to_arrow_schema(&reader_schema)?;
            let blocks = create_log_file_reader(dir.path().to_str().unwrap(), "log")
                .await?
                .with_reader_schema(Some(reader_schema))
                .read_all_blocks(&InstantRange::up_to("20250101000000000", "utc"))
                .await;
            read.push(blocks.map_err(|e| e.to_string()).map(|blocks| {
                let batch = &blocks[0].record_batches().unwrap().data_batches[0];
                assert_eq!(batch.schema().as_ref(), &expected);
                let text = batch
                    .column(0)
                    .as_string_opt::<i32>()
                    .unwrap_or_else(|| batch.column(1).as_struct().column(0).as_string());
                text.iter().flatten().map(String::from).collect::<Vec<_>>()
            }));
        }
        let text = Ok(vec!["2024-01-01T12:00:00.000001Z".to_string()]);
        assert_eq!(read, [text.clone(), text]);
        Ok(())
    }

