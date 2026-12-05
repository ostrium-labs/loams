//! `groupUniqArray`'s state of a `String` or `FixedString`
//! (`AggregateFunctionGroupUniqArrayGeneric<true>`): the count as a
//! `VarUInt`, then each value's length and bytes, in the order its
//! `HashSetWithSavedHash` iterates them ([`super::order`], R29.10). The
//! partial state is the list of distinct values in the order they were first
//! seen, which decides that order; a state read back is that list in the
//! order it was written, as ClickHouse's `-Merge` inserts it.
//!
//! Other value types (numbers, kept in a `HashSet` with `HashCRC32` and a
//! table sized from the count when read back, and 8-bit values, kept in a
//! bitmap) are `48`.

use datafusion::arrow::array::{Array, ArrayRef, new_empty_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use loams_house_types::{ChError, ChType};

use super::Codec;
use super::codec::{Reader, from_memory, put_string, put_varuint, string};
use super::order::string_hash_set_order;

/// Whether the engine writes `groupUniqArray`'s state of `t`.
pub fn supported(t: &ChType) -> bool {
    matches!(t, ChType::String | ChType::FixedString(_))
}

fn logical(e: impl std::fmt::Display) -> ChError {
    ChError::logical_error(e.to_string())
}

/// The bytes of each value of `values` (a `String` or `FixedString` column).
fn bytes_of(values: &ArrayRef) -> Result<Vec<Vec<u8>>, ChError> {
    (0..values.len())
        .map(
            |i| match ScalarValue::try_from_array(values, i).map_err(logical)? {
                ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s)) => Ok(s.into_bytes()),
                ScalarValue::Binary(Some(b))
                | ScalarValue::LargeBinary(Some(b))
                | ScalarValue::BinaryView(Some(b))
                | ScalarValue::FixedSizeBinary(_, Some(b)) => Ok(b),
                other => Err(logical(format!(
                    "groupUniqArray's value {other:?} is not a string"
                ))),
            },
        )
        .collect()
}

/// The order ClickHouse's set iterates the distinct `values` in, when they
/// were inserted in their order.
pub fn hash_set_order(values: &ArrayRef) -> Result<Vec<usize>, ChError> {
    let bytes = bytes_of(values)?;
    let keys: Vec<&[u8]> = bytes.iter().map(Vec::as_slice).collect();
    Ok(string_hash_set_order(&keys))
}

/// `groupUniqArray`'s codec of values of `t`; the partial state is a list.
#[derive(Debug)]
pub struct GroupUniqArrayCodec {
    /// The values' type (`String` or `FixedString(N)`).
    pub t: ChType,
    /// The partial state's list type.
    pub dt: DataType,
}

impl Codec for GroupUniqArrayCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let values = match state.first() {
            Some(ScalarValue::List(l)) if !l.is_null(0) => l.value(0),
            Some(ScalarValue::List(_)) => {
                put_varuint(out, 0);
                return Ok(());
            }
            other => {
                return Err(logical(format!("groupUniqArray's partial state {other:?}")));
            }
        };
        let bytes = bytes_of(&values)?;
        let keys: Vec<&[u8]> = bytes.iter().map(Vec::as_slice).collect();
        put_varuint(out, keys.len() as u64);
        for i in string_hash_set_order(&keys) {
            put_string(out, keys[i]);
        }
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let n = r.varuint()?;
        let mut values = Vec::with_capacity(n.min(1 << 16) as usize);
        for _ in 0..n {
            let b = r.string()?;
            values.push(match &self.t {
                ChType::FixedString(_) => from_memory(&self.t, b)?,
                _ => ScalarValue::Utf8(Some(string(b)?)),
            });
        }
        let DataType::List(item) = &self.dt else {
            return Err(logical("groupUniqArray's state is not a list"));
        };
        let array = if values.is_empty() {
            new_empty_array(item.data_type())
        } else {
            ScalarValue::iter_to_array(values).map_err(logical)?
        };
        let list = super::super::list_scalar(array, item).map_err(logical)?;
        Ok(vec![list])
    }
}
