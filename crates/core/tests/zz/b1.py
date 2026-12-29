f='crates/core/src/schema/batch_evolution.rs'; s=open(f).read()
a='''    RecordBatch::try_new(target.clone(), columns)
        .map_err(|e| CoreError::Schema(format!("evolution: rebuild under target schema: {e}")))'''
assert s.count(a)==1
b='''    // A value that does not fit its new type reads as null, also in a required column.
    let mut out = target.clone();
    let misfits = |i: usize, f: &FieldRef| {
        !f.is_nullable()
            && matches!(f.data_type(), DataType::Decimal128(_, _))
            && columns[i].null_count() > 0
    };
    if target.fields().iter().enumerate().any(|(i, f)| misfits(i, f)) {
        let fields: Vec<FieldRef> = target
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| if misfits(i, f) { Arc::new(f.as_ref().clone().with_nullable(true)) } else { f.clone() })
            .collect();
        out = Arc::new(arrow_schema::Schema::new_with_metadata(fields, target.metadata().clone()));
    }
    RecordBatch::try_new(out, columns)
        .map_err(|e| CoreError::Schema(format!("evolution: rebuild under target schema: {e}")))'''
open(f,'w').write(s.replace(a,b)); print("B1 applied")
