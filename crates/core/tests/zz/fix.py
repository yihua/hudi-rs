f='crates/core/src/write/rewrite/handles/mod.rs'; s=open(f).read()
a='''                    crate::write::variant::validate(field, array)?;
                    let version'''
assert s.count(a)==1
s=s.replace(a,'''                    let field = if array.data_type() == input.data_type() {
                        input.as_ref()
                    } else {
                        field
                    };
                    crate::write::variant::validate(field, array)?;
                    let version''')
open(f,'w').write(s); print("FIX applied")
