use hudi_core::error::Result;
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::SampleTable;

#[tokio::test]
async fn start_zero() -> Result<()> {
    let url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
    let table = Table::new(url.path()).await?;
    for slice in table.get_file_slices(&ReadOptions::new()).await? {
        for start in ["0", "19700101000000000"] {
            let reader = FileGroupReader::new_with_options(
                url.path(),
                [("hoodie.read.start.timestamp", start)],
            )
            .await?;
            let rows = reader
                .read_file_slice(&slice, &ReadOptions::new())
                .await
                .map(|batch| batch.num_rows())
                .map_err(|e| e.to_string());
            println!("log files: {}, start: {start}, {rows:?}", slice.log_files.len());
        }
    }
    Ok(())
}
