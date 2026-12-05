//! `hex` (`FunctionHex`, `src/Functions/FunctionsCodingHex.cpp`): uppercase
//! hexadecimal of a value's bytes. A string, `FixedString` or
//! `AggregateFunction` state is its bytes in order (plan HE1 Task 29 reads
//! states as `hex(fState(x))`); an integer its value's bytes from the most
//! significant, without leading zero bytes (at least one); a float its bytes
//! in memory (little-endian); `Date` and `DateTime` their integers.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StringBuilder};
use datafusion::common::ScalarValue;
use loams_house_sql::Registry;
use loams_house_types::{ChError, ChType};

use crate::func::typed::{ChFn, Nulls, arity, kernel, typer};

fn hex_into(out: &mut String, bytes: &[u8]) {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    for b in bytes {
        out.push(DIGITS[usize::from(b >> 4)] as char);
        out.push(DIGITS[usize::from(b & 0xf)] as char);
    }
}

fn supported(t: &ChType) -> bool {
    matches!(
        t,
        ChType::String
            | ChType::FixedString(_)
            | ChType::AggregateFunction(_)
            | ChType::UInt8
            | ChType::UInt16
            | ChType::UInt32
            | ChType::UInt64
            | ChType::Int8
            | ChType::Int16
            | ChType::Int32
            | ChType::Int64
            | ChType::Float32
            | ChType::Float64
            | ChType::Date
            | ChType::DateTime(_)
    )
}

/// The integer's bytes from the most significant, leading zero bytes
/// dropped (one byte at least).
fn int_bytes(v: u64) -> Vec<u8> {
    let b = v.to_be_bytes();
    let skip = b.iter().take(7).take_while(|x| **x == 0).count();
    b[skip..].to_vec()
}

fn hex_of(t: &ChType, v: &ScalarValue, out: &mut String) -> Result<(), ChError> {
    let bad = || ChError::logical_error(format!("hex: a value {v:?} of {t}"));
    match (t, v) {
        (_, ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)))
        | (_, ScalarValue::Utf8View(Some(s))) => hex_into(out, s.as_bytes()),
        (
            _,
            ScalarValue::Binary(Some(b))
            | ScalarValue::LargeBinary(Some(b))
            | ScalarValue::BinaryView(Some(b))
            | ScalarValue::FixedSizeBinary(_, Some(b)),
        ) => hex_into(out, b),
        (_, ScalarValue::Float32(Some(f))) => hex_into(out, &f.to_le_bytes()),
        (_, ScalarValue::Float64(Some(f))) => hex_into(out, &f.to_le_bytes()),
        (ChType::Date, ScalarValue::Date32(Some(d))) => hex_into(out, &int_bytes(*d as u16 as u64)),
        (ChType::DateTime(_), ScalarValue::TimestampSecond(Some(s), _)) => {
            hex_into(out, &int_bytes(*s as u32 as u64));
        }
        (ChType::Int8, ScalarValue::Int8(Some(x))) => hex_into(out, &int_bytes(*x as u8 as u64)),
        (ChType::Int16, ScalarValue::Int16(Some(x))) => {
            hex_into(out, &int_bytes(*x as u16 as u64));
        }
        (ChType::Int32, ScalarValue::Int32(Some(x))) => {
            hex_into(out, &int_bytes(*x as u32 as u64));
        }
        (ChType::Int64, ScalarValue::Int64(Some(x))) => hex_into(out, &int_bytes(*x as u64)),
        (_, ScalarValue::UInt8(Some(x))) => hex_into(out, &int_bytes(u64::from(*x))),
        (_, ScalarValue::UInt16(Some(x))) => hex_into(out, &int_bytes(u64::from(*x))),
        (_, ScalarValue::UInt32(Some(x))) => hex_into(out, &int_bytes(u64::from(*x))),
        (_, ScalarValue::UInt64(Some(x))) => hex_into(out, &int_bytes(*x)),
        _ => return Err(bad()),
    }
    Ok(())
}

/// Registers `hex`.
pub fn register(r: &mut Registry) {
    ChFn::new(
        "hex",
        Nulls::Default,
        typer(|s| {
            arity(s, 1, 1)?;
            let t = &s.types[0];
            if !supported(t) {
                return Err(ChError::unsupported(format!("hex of {t}")));
            }
            Ok(ChType::String)
        }),
        kernel(|c| {
            let a = &c.args[0];
            let t = &c.types[0];
            let mut b = StringBuilder::with_capacity(c.rows, c.rows * 8);
            let mut s = String::new();
            for i in 0..c.rows {
                if a.is_null(i) {
                    b.append_null();
                    continue;
                }
                let v = ScalarValue::try_from_array(a, i)
                    .map_err(|e| ChError::logical_error(e.to_string()))?;
                s.clear();
                hex_of(t, &v, &mut s)?;
                b.append_value(&s);
            }
            Ok(Arc::new(b.finish()) as ArrayRef)
        }),
    )
    .register(r);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_drop_leading_zero_bytes() {
        assert_eq!(int_bytes(0), vec![0]);
        assert_eq!(int_bytes(255), vec![255]);
        assert_eq!(int_bytes(256), vec![1, 0]);
    }
}
