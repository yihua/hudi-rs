import sys
p=sys.argv[1]+'/crates/core/src/file_group/log_file/reader.rs'; s=open(p).read()
m='    #[tokio::test]\n    async fn test_read_log_file_with_parquet_data_block'; assert s.count(m)==1
s=s.replace(m,open(sys.argv[2]).read()+m)
u='    use crate::file_group::log_file::log_block::CommandBlock;\n'; assert s.count(u)==1
if 'log_file::writer::LogFileWriter;' not in s.split('mod tests')[1]: s=s.replace(u,u+'    use crate::file_group::log_file::writer::LogFileWriter;\n')
open(p,'w').write(s)
