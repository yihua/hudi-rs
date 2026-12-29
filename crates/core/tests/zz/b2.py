f='crates/core/src/schema/resolver.rs'; s=open(f).read()
assert s.count("    to_arrow_schema(&avro_schema)\n")==1 and s.count("    to_arrow_schema(&avro)\n")==1
s=s.replace("    to_arrow_schema(&avro_schema)\n","    to_arrow_schema(&avro_schema).map(decimals_nullable)\n").replace("    to_arrow_schema(&avro)\n","    to_arrow_schema(&avro).map(decimals_nullable)\n")
s=s.replace("/// Convert an Avro schema in JSON form to an Arrow schema.\n",'''fn decimals_nullable(schema: Schema) -> Schema {
    let fields: Vec<arrow_schema::Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let decimal = matches!(f.data_type(), arrow_schema::DataType::Decimal128(_, _));
            f.as_ref().clone().with_nullable(f.is_nullable() || decimal)
        })
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Convert an Avro schema in JSON form to an Arrow schema.
''',1)
open(f,'w').write(s); print("B2 applied")
