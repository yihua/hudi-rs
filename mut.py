import sys
p='crates/core/src/timeline/instant.rs'; s=open(p).read()
m={'java':('    let previous = time\n','    let time = if instant.len() == 14 { time + TimeDelta::milliseconds(999) } else { time };\n    let previous = time\n'),
   'none':('.checked_sub_signed(TimeDelta::milliseconds(1))\n        .ok_or_else(|| {\n            CoreError::TimestampParsingError(format!("no instant precedes','.checked_sub_signed(TimeDelta::milliseconds(0))\n        .ok_or_else(|| {\n            CoreError::TimestampParsingError(format!("no instant precedes')}[sys.argv[1]]
assert s.count(m[0])==1,(sys.argv[1],s.count(m[0])); open(p,'w').write(s.replace(*m)); print('MUT',sys.argv[1])
