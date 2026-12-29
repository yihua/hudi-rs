f="crates/core/src/schema/batch_evolution.rs"; s=open(f).read()
a="    RecordBatch::try_new(target.clone(), columns)\n"; assert s.count(a)==1
open(f,"w").write(s.replace(a,"    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(num_rows));\n    RecordBatch::try_new_with_options(target.clone(), columns, &options)\n"))
