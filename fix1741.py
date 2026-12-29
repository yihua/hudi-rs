import re
p='crates/core/src/statistics/mod.rs'; s=open(p).read()
old='''        data_type: &DataType,
        descr: &ColumnDescriptor,
        stats: &ParquetStatistics,
    ) -> Self {
        let (min_value, max_value) =
            parquet_stats_to_min_max_arrays(stats, data_type, parquet_time_unit(descr));
'''
new='''        data_type: &DataType,
        stats: &ParquetStatistics,
    ) -> Self {
        Self::with_file_unit(column_name, data_type, None, stats)
    }

    pub(crate) fn from_column_chunk(
        column_name: &str,
        data_type: &DataType,
        descr: &ColumnDescriptor,
        stats: &ParquetStatistics,
    ) -> Self {
        let utc = match descr.logical_type_ref() {
            Some(LogicalType::Timestamp(t)) => t.is_adjusted_to_u_t_c,
            _ => true,
        };
        let unit = parquet_time_unit(descr).filter(|unit| {
            let file = DataType::Timestamp(*unit, utc.then(|| "UTC".into()));
            !crate::schema::batch_evolution::is_value_reinterpreting(&file, data_type)
        });
        Self::with_file_unit(column_name, data_type, unit, stats)
    }

    fn with_file_unit(
        column_name: &str,
        data_type: &DataType,
        file_unit: Option<TimeUnit>,
        stats: &ParquetStatistics,
    ) -> Self {
        let (min_value, max_value) = parquet_stats_to_min_max_arrays(stats, data_type, file_unit);
'''
assert s.count(old)==1; s=s.replace(old,new)
c='ColumnStatistics::from_parquet_statistics(\n                        col_name,'
assert s.count(c)==1; s=s.replace(c,c.replace('from_parquet_statistics','from_column_chunk')); open(p,'w').write(s)
p='crates/core/src/statistics/variant.rs'; s=open(p).read(); c='ColumnStatistics::from_parquet_statistics('; assert s.count(c)==1; open(p,'w').write(s.replace(c,'ColumnStatistics::from_column_chunk('))
p='crates/core/src/schema/batch_evolution.rs'; s=open(p).read(); c='\nfn is_value_reinterpreting('; assert s.count(c)==1; open(p,'w').write(s.replace(c,'\npub(crate) fn is_value_reinterpreting('))
print('FIX applied')
