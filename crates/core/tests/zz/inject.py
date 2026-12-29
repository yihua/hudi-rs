import sys
f="crates/core/src/file_group/reader_v2/buffer/key_based.rs"
s=open(f).read(); at=s.index("\nmod tests {"); k="    fn build_pu_event_buffer()"; i=s.index(k,at)
open(f,"w").write(s[:i]+open(sys.argv[1]).read()+s[i:])
