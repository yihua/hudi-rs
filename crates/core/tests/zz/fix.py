import re,sys
f='crates/core/src/schema/batch_evolution.rs'; s=open(f).read()
a='''            arrow_cast::cast(&floats_to_decimal_strings(src, *scale)?, tt)
                .map_err(|e| CoreError::Schema(format!("evolution float->decimal: {e}")))
'''
b='''            let to_decimal = |values: &ArrayRef| {
                arrow_cast::cast(values, tt)
                    .map_err(|e| CoreError::Schema(format!("evolution float->decimal: {e}")))
            };
            let rounded = to_decimal(&floats_to_decimal_strings(src, *scale)?)?;
            if target_field.is_nullable() || rounded.null_count() == src.null_count() {
                return Ok(rounded);
            }
            let fits = arrow_array::BooleanArray::from_iter(
                (0..rounded.len()).map(|row| Some(rounded.is_valid(row))),
            );
            arrow_select::zip::zip(&fits, &rounded, &to_decimal(src)?)
                .map_err(|e| CoreError::Schema(format!("evolution float->decimal: {e}")))
'''
assert s.count(a)==1; open(f,'w').write(s.replace(a,b)); print("FIX applied")
