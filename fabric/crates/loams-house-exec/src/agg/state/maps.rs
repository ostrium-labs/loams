//! The states of `sumMap` and `maxMap` (D1800 as amended 2026-12-05, R29.10):
//!
//! * over a `Map(K, V)`, the `-Map` combinator (`AggregateFunctionMap.cpp`):
//!   the number of keys as a `VarUInt`, then each key (a `String` or
//!   `FixedString` as its length and bytes, an integer as its bytes) and its
//!   nested function's state, in the order its libc++ `std::unordered_map`
//!   iterates the keys ([`super::order`]). The partial state lists the keys
//!   in the order they were first seen, which decides that order; a state
//!   read back lists them as written, the order ClickHouse's `-Merge`
//!   inserts them in;
//! * over arrays (`sumMappedArrays`, `maxMappedArrays`, versioned: state
//!   version 1, `AggregateFunction(1, sumMap, Array(K), Array(V))`): the
//!   number of keys, then each key in ascending order (its `std::map`) and
//!   each of its values in the promoted type (`UInt64`, `Int64`, `Float64`,
//!   a 16- or 32-byte decimal; a `String` as it is).

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use loams_house_types::{ChError, ChType};

use super::codec::{
    Reader, decimal_width, fixed_width, from_memory, native_int, put_string, put_varuint,
    read_value, write_value,
};
use super::order::{libcxx_string_hash, unordered_map_order};
use super::{Codec, CodecRef};

fn logical(e: impl std::fmt::Display) -> ChError {
    ChError::logical_error(e.to_string())
}

/// Whether the `-Map` combinator's state is written for keys of `t`
/// (`AggregateFunctionMap<String>` and the integer `KeyType`s up to 64
/// bits).
pub fn map_key_supported(t: &ChType) -> bool {
    matches!(
        t,
        ChType::String
            | ChType::FixedString(_)
            | ChType::UInt8
            | ChType::UInt16
            | ChType::UInt32
            | ChType::UInt64
            | ChType::Int8
            | ChType::Int16
            | ChType::Int32
            | ChType::Int64
            | ChType::Date
            | ChType::DateTime(_)
    )
}

/// The bytes of a `String` or `FixedString` scalar.
fn string_bytes(v: &ScalarValue) -> Result<&[u8], ChError> {
    match v {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Ok(s.as_bytes()),
        ScalarValue::Binary(Some(b))
        | ScalarValue::LargeBinary(Some(b))
        | ScalarValue::BinaryView(Some(b))
        | ScalarValue::FixedSizeBinary(_, Some(b)) => Ok(b),
        ScalarValue::Dictionary(_, inner) => string_bytes(inner),
        other => Err(logical(format!("A map key {other:?} that is not a string"))),
    }
}

/// libc++'s hash of a key: CityHash of a string's bytes, an integer as it
/// is (signed ones widened with their sign).
fn key_hash(t: &ChType, v: &ScalarValue) -> Result<u64, ChError> {
    match t {
        ChType::String | ChType::FixedString(_) => Ok(libcxx_string_hash(string_bytes(v)?)),
        _ => {
            let i = native_int(t, v)?.ok_or_else(|| logical("A NULL map key"))?;
            Ok(i as i64 as u64)
        }
    }
}

fn write_key(t: &ChType, v: &ScalarValue, out: &mut Vec<u8>) -> Result<(), ChError> {
    match t {
        ChType::String | ChType::FixedString(_) => {
            put_string(out, string_bytes(v)?);
            Ok(())
        }
        _ => write_value(t, v, out),
    }
}

fn read_key(t: &ChType, r: &mut Reader<'_>) -> Result<ScalarValue, ChError> {
    match t {
        ChType::FixedString(_) => from_memory(t, r.string()?),
        _ => read_value(t, r),
    }
}

/// The `-Map` combinator's codec: the partial state is one list of structs,
/// each a key and its nested function's partial state.
#[derive(Debug)]
pub struct MapCodec {
    /// The keys' type.
    pub key: ChType,
    /// The nested function's codec.
    pub nested: CodecRef,
    /// The Arrow types of a struct's fields: the key, then the nested
    /// partial state's.
    pub types: Vec<DataType>,
}

impl Codec for MapCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let Some(ScalarValue::List(list)) = state.first() else {
            return Err(logical(format!("-Map's partial state {state:?}")));
        };
        if list.is_null(0) {
            put_varuint(out, 0);
            return Ok(());
        }
        let entries = list.value(0);
        let columns: Vec<ArrayRef> = entries.as_struct().columns().to_vec();
        let n = entries.len();
        let row = |i: usize| -> Result<Vec<ScalarValue>, ChError> {
            columns
                .iter()
                .map(|c| ScalarValue::try_from_array(c, i).map_err(logical))
                .collect()
        };
        let mut rows = Vec::with_capacity(n);
        let mut hashes = Vec::with_capacity(n);
        for i in 0..n {
            let r = row(i)?;
            hashes.push(key_hash(&self.key, &r[0])?);
            rows.push(r);
        }
        put_varuint(out, n as u64);
        for i in unordered_map_order(&hashes) {
            write_key(&self.key, &rows[i][0], out)?;
            self.nested.write(&rows[i][1..], out)?;
        }
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let n = r.varuint()?;
        let mut rows = Vec::with_capacity(n.min(1 << 16) as usize);
        for _ in 0..n {
            let mut row = vec![read_key(&self.key, r)?];
            row.extend(self.nested.read(r)?);
            rows.push(row);
        }
        Ok(vec![
            super::super::state_struct_list(&self.types, rows).map_err(logical)?,
        ])
    }

    fn version(&self) -> Option<u32> {
        self.nested.version()
    }
}

/// Whether the engine writes the mapped-arrays state of keys of `key` and
/// values (as the function keeps them) of `values`, for `sum` or `max`.
pub fn mapped_supported(key: &ChType, values: &[ChType], sum: bool) -> bool {
    let key_ok = *key == ChType::String
        || matches!(
            key,
            ChType::UInt8
                | ChType::UInt16
                | ChType::UInt32
                | ChType::UInt64
                | ChType::Int8
                | ChType::Int16
                | ChType::Int32
                | ChType::Int64
        );
    key_ok
        && values
            .iter()
            .all(|v| promoted(v).is_some() || (!sum && *v == ChType::String))
}

/// The width of a value of `t` in its promoted form
/// (`promoteNumericType`): integers and floats 8 bytes, decimals 16 or 32.
fn promoted(t: &ChType) -> Option<usize> {
    match t {
        ChType::UInt8
        | ChType::UInt16
        | ChType::UInt32
        | ChType::UInt64
        | ChType::Int8
        | ChType::Int16
        | ChType::Int32
        | ChType::Int64
        | ChType::Float32
        | ChType::Float64 => Some(8),
        ChType::Decimal { precision, .. } => Some(if *precision <= 38 { 16 } else { 32 }),
        _ => None,
    }
}

/// The mapped-arrays codec: the partial state is a list of keys, then one
/// list of values per values argument, keys in ascending order.
#[derive(Debug)]
pub struct MappedCodec {
    /// The keys' type.
    pub key: ChType,
    /// The values' types as the function keeps them.
    pub values: Vec<ChType>,
}

impl MappedCodec {
    fn write_promoted(
        &self,
        t: &ChType,
        v: &ScalarValue,
        out: &mut Vec<u8>,
    ) -> Result<(), ChError> {
        match t {
            ChType::String => write_value(t, v, out),
            ChType::Float32 | ChType::Float64 => {
                let x = match v {
                    ScalarValue::Float32(Some(x)) => f64::from(*x),
                    ScalarValue::Float64(Some(x)) => *x,
                    _ => 0.0,
                };
                out.extend_from_slice(&x.to_le_bytes());
                Ok(())
            }
            ChType::Decimal { precision, .. } if *precision > 38 => write_value(t, v, out),
            _ => {
                let width = promoted(t).ok_or_else(|| logical(format!("a mapped value of {t}")))?;
                let i = if v.is_null() {
                    0
                } else {
                    native_int(t, v)?.unwrap_or(0)
                };
                out.extend_from_slice(&i.to_le_bytes()[..width]);
                Ok(())
            }
        }
    }

    fn read_promoted(&self, t: &ChType, r: &mut Reader<'_>) -> Result<ScalarValue, ChError> {
        match t {
            ChType::String => read_value(t, r),
            ChType::Float32 => Ok(ScalarValue::Float32(Some(r.f64()? as f32))),
            ChType::Float64 => Ok(ScalarValue::Float64(Some(r.f64()?))),
            ChType::Decimal { precision, .. } if *precision > 38 => read_value(t, r),
            ChType::Decimal { precision, .. } => {
                let b = r.bytes(16)?;
                from_memory(t, &b[..decimal_width(*precision)])
            }
            _ => {
                let b = r.bytes(8)?;
                let width =
                    fixed_width(t).ok_or_else(|| logical(format!("a mapped value of {t}")))?;
                from_memory(t, &b[..width])
            }
        }
    }
}

impl Codec for MappedCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let list = |s: &ScalarValue| -> Result<Option<ArrayRef>, ChError> {
            match s {
                ScalarValue::List(l) if l.is_null(0) => Ok(None),
                ScalarValue::List(l) => Ok(Some(l.value(0))),
                other => Err(logical(format!("a mapped-arrays partial state {other:?}"))),
            }
        };
        let Some(keys) = state.first().map(list).transpose()?.flatten() else {
            put_varuint(out, 0);
            return Ok(());
        };
        let values = state[1..]
            .iter()
            .map(|s| list(s)?.ok_or_else(|| logical("a mapped-arrays state without values")))
            .collect::<Result<Vec<_>, _>>()?;
        put_varuint(out, keys.len() as u64);
        for i in 0..keys.len() {
            let k = ScalarValue::try_from_array(&keys, i).map_err(logical)?;
            write_value(&self.key, &k, out)?;
            for (c, t) in self.values.iter().enumerate() {
                let v = ScalarValue::try_from_array(&values[c], i).map_err(logical)?;
                self.write_promoted(t, &v, out)?;
            }
        }
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let n = r.varuint()?;
        let mut keys = Vec::new();
        let mut values: Vec<Vec<ScalarValue>> = vec![Vec::new(); self.values.len()];
        for _ in 0..n {
            keys.push(read_value(&self.key, r)?);
            for (c, t) in self.values.iter().enumerate() {
                values[c].push(self.read_promoted(t, r)?);
            }
        }
        let list = |t: &ChType, vs: Vec<ScalarValue>| -> Result<ScalarValue, ChError> {
            let dt = super::super::arrow_type(t).map_err(logical)?;
            let array = if vs.is_empty() {
                datafusion::arrow::array::new_empty_array(&dt)
            } else {
                super::super::conform(ScalarValue::iter_to_array(vs).map_err(logical)?, &dt)
                    .map_err(logical)?
            };
            super::super::state_list(array).map_err(logical)
        };
        let mut s = vec![list(&self.key, keys)?];
        for (c, vs) in values.into_iter().enumerate() {
            s.push(list(&self.values[c], vs)?);
        }
        Ok(s)
    }

    fn version(&self) -> Option<u32> {
        Some(1)
    }
}

#[cfg(test)]
mod tests {
    use loams_house_types::ChType;

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    /// A `sumMap` state as clickhouse-server 26.9.2.8 stored it in a part
    /// (`input`, `output`, `m2`, `m5`), and as it reads it back: `hex` of the
    /// column shows `m5`, `m2`, `output`, `input`.
    #[test]
    fn a_stored_map_state_reads_back_reordered() {
        let ChType::AggregateFunction(spec) =
            loams_house_types::parse("AggregateFunction(sumMap, Map(String, UInt64))").unwrap()
        else {
            panic!("not a state type");
        };
        let raw = unhex(
            "0405696E707574CA3A000000000000066F75747075745EB0000000000000026D3232000000000000\
             00026D353200000000000000",
        );
        let read = super::super::deserialized(&spec, &raw).unwrap();
        assert_eq!(
            read,
            unhex(
                "04026D353200000000000000026D323200000000000000066F75747075745EB00000000000\
                 0005696E707574CA3A000000000000"
            )
        );
    }
}
