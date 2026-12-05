//! The states of `min`, `max`, `any` and `anyLast` (`SingleValueData.cpp`):
//! a value or none. A `String` is its length with a terminating zero as an
//! `Int32` (`-1` for none), its bytes and the zero; any other type a
//! presence byte, then the value's binary form.

use datafusion::common::ScalarValue;
use loams_house_types::{ChError, ChType};

use super::Codec;
use super::codec::{Reader, read_value, string, write_value};

/// Appends a single value of `t` (`None`: no value), as `SingleValueData`'s
/// `write` for the type.
pub fn write_single(t: &ChType, v: Option<&ScalarValue>, out: &mut Vec<u8>) -> Result<(), ChError> {
    if *t == ChType::String {
        let Some(v) = v else {
            out.extend_from_slice(&(-1i32).to_le_bytes());
            return Ok(());
        };
        let mut bytes = Vec::new();
        write_value(t, v, &mut bytes)?;
        // `write_value` wrote a length prefix; the single value's form is
        // the length with its zero, the bytes and the zero.
        let mut r = Reader::new(&bytes);
        let s = r.string()?;
        let n = i32::try_from(s.len() + 1)
            .map_err(|_| ChError::unsupported("A String of 2 GiB or more in an aggregate state"))?;
        out.extend_from_slice(&n.to_le_bytes());
        out.extend_from_slice(s);
        out.push(0);
        return Ok(());
    }
    match v {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            write_value(t, v, out)?;
        }
    }
    Ok(())
}

/// Reads a single value of `t` ([`write_single`]'s form).
pub fn read_single(t: &ChType, r: &mut Reader<'_>) -> Result<Option<ScalarValue>, ChError> {
    if *t == ChType::String {
        let n = r.i32()?;
        if n < 0 {
            return Ok(None);
        }
        if n == 0 {
            // ClickHouse's compatibility with an old format: an empty value.
            return Ok(Some(ScalarValue::Utf8(Some(String::new()))));
        }
        let b = r.bytes(n as usize)?;
        let b = b.strip_suffix(&[0]).unwrap_or(b);
        return Ok(Some(ScalarValue::Utf8(Some(string(b)?))));
    }
    if r.bool()? {
        Ok(Some(read_value(t, r)?))
    } else {
        Ok(None)
    }
}

/// A `NULL` of `t`'s layout (an absent value in a partial state).
pub fn absent(t: &ChType) -> Result<ScalarValue, ChError> {
    super::super::null_scalar(t).map_err(|e| ChError::logical_error(e.to_string()))
}

/// The codec of `min`, `max`, `any` and `anyLast` of `t`: the partial state
/// is the value, `NULL` for none.
#[derive(Debug)]
pub struct PickCodec {
    /// The value's type.
    pub t: ChType,
}

impl Codec for PickCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let v = state.first().filter(|v| !v.is_null());
        write_single(&self.t, v, out)
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        Ok(vec![match read_single(&self.t, r)? {
            Some(v) => v,
            None => absent(&self.t)?,
        }])
    }
}
