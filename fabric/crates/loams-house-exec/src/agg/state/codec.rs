//! ClickHouse's binary encodings inside aggregate states (D1800): `VarUInt`,
//! little-endian numbers, and each value type's `serializeBinary`
//! (`src/IO/VarInt.h`, `src/DataTypes/Serializations/`, Apache-2.0).
//!
//! Values are read and written in the engine's Arrow layout
//! (`loams_house_types::arrow`): a `Date` is `Date32` days here and a `UInt16`
//! in the state, a `DateTime64(3)` milliseconds here and ticks there, a
//! `UUID` its text's bytes here and two little-endian halves there.

use datafusion::arrow::datatypes::i256;
use datafusion::common::ScalarValue;
use loams_house_types::arrow::{ticks_per_unit, time_unit};
use loams_house_types::{ChError, ChType};

/// `33 CANNOT_READ_ALL_DATA`: a state shorter than its encoding says.
pub fn eof() -> ChError {
    ChError {
        code: 33,
        name: "CANNOT_READ_ALL_DATA",
        message: "Cannot read all data in an aggregate function state".into(),
    }
}

/// `117 INCORRECT_DATA`: a state that does not decode.
pub fn incorrect(message: impl Into<String>) -> ChError {
    ChError {
        code: 117,
        name: "INCORRECT_DATA",
        message: message.into(),
    }
}

/// A state being read.
#[derive(Debug)]
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    /// A reader at the start of `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Whether every byte was read.
    pub fn at_end(&self) -> bool {
        self.pos >= self.buf.len()
    }

    /// The bytes read since `start` (a position from [`Reader::position`]).
    pub fn since(&self, start: usize) -> &'a [u8] {
        &self.buf[start..self.pos]
    }

    /// The position of the next byte.
    pub fn position(&self) -> usize {
        self.pos
    }

    /// The next `n` bytes.
    pub fn bytes(&mut self, n: usize) -> Result<&'a [u8], ChError> {
        let end = self.pos.checked_add(n).ok_or_else(eof)?;
        let b = self.buf.get(self.pos..end).ok_or_else(eof)?;
        self.pos = end;
        Ok(b)
    }

    /// The next `N` bytes.
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], ChError> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.bytes(N)?);
        Ok(a)
    }

    /// A byte.
    pub fn u8(&mut self) -> Result<u8, ChError> {
        Ok(self.bytes(1)?[0])
    }

    /// A `bool` (any non-zero byte is true, as `readBinary(bool)`).
    pub fn bool(&mut self) -> Result<bool, ChError> {
        Ok(self.u8()? != 0)
    }

    /// A little-endian `UInt64`.
    pub fn u64(&mut self) -> Result<u64, ChError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    /// A little-endian `Int32`.
    pub fn i32(&mut self) -> Result<i32, ChError> {
        Ok(i32::from_le_bytes(self.array()?))
    }

    /// A little-endian `Float64`.
    pub fn f64(&mut self) -> Result<f64, ChError> {
        Ok(f64::from_le_bytes(self.array()?))
    }

    /// A `VarUInt` (LEB128, at most ten bytes).
    pub fn varuint(&mut self) -> Result<u64, ChError> {
        let mut v = 0u64;
        for i in 0..10 {
            let b = self.u8()?;
            v |= u64::from(b & 0x7f) << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Ok(v)
    }

    /// A `VarInt` (zigzag over a `VarUInt`).
    pub fn varint(&mut self) -> Result<i64, ChError> {
        let u = self.varuint()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }

    /// A length-prefixed string's bytes.
    pub fn string(&mut self) -> Result<&'a [u8], ChError> {
        let n = self.varuint()?;
        let n = usize::try_from(n).map_err(|_| eof())?;
        self.bytes(n)
    }
}

/// Appends a `VarUInt` (LEB128).
pub fn put_varuint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// Appends a `VarInt` (zigzag).
pub fn put_varint(out: &mut Vec<u8>, value: i64) {
    put_varuint(out, ((value << 1) ^ (value >> 63)) as u64);
}

/// Appends a length-prefixed string.
pub fn put_string(out: &mut Vec<u8>, bytes: &[u8]) {
    put_varuint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// The width of a `Decimal(precision, _)` in memory: 4, 8, 16 or 32 bytes.
pub fn decimal_width(precision: u8) -> usize {
    match precision {
        0..=9 => 4,
        10..=18 => 8,
        19..=38 => 16,
        _ => 32,
    }
}

/// The width of a value of `t` in ClickHouse's memory, for the types whose
/// binary form is their bytes in memory (`None` for the others: `String`,
/// `Nullable`, composites).
pub fn fixed_width(t: &ChType) -> Option<usize> {
    Some(match t {
        ChType::UInt8 | ChType::Int8 | ChType::Bool | ChType::Enum8(_) => 1,
        ChType::UInt16 | ChType::Int16 | ChType::Date | ChType::Enum16(_) => 2,
        ChType::UInt32
        | ChType::Int32
        | ChType::Float32
        | ChType::Date32
        | ChType::DateTime(_)
        | ChType::IPv4 => 4,
        ChType::UInt64
        | ChType::Int64
        | ChType::Float64
        | ChType::DateTime64(..)
        | ChType::Interval(_) => 8,
        ChType::Uuid | ChType::IPv6 => 16,
        ChType::Decimal { precision, .. } => decimal_width(*precision),
        ChType::FixedString(n) => *n as usize,
        _ => return None,
    })
}

fn unsupported(t: &ChType) -> ChError {
    ChError::unsupported(format!("An aggregate function state holding {t}"))
}

fn mismatch(t: &ChType, v: &ScalarValue) -> ChError {
    ChError::logical_error(format!(
        "A state value {v:?} is not of the type {t} (Loams House engine)"
    ))
}

/// The value of `v` (a value of `t` in the engine's layout) as the integer
/// ClickHouse keeps in memory, for the integer-like types (integers, `Bool`,
/// enums, dates, times, `IPv4`, decimals up to 38 digits).
pub fn native_int(t: &ChType, v: &ScalarValue) -> Result<Option<i128>, ChError> {
    let i = match v {
        ScalarValue::UInt8(x) => x.map(i128::from),
        ScalarValue::UInt16(x) => x.map(i128::from),
        ScalarValue::UInt32(x) => x.map(i128::from),
        ScalarValue::UInt64(x) => x.map(i128::from),
        ScalarValue::Int8(x) => x.map(i128::from),
        ScalarValue::Int16(x) => x.map(i128::from),
        ScalarValue::Int32(x) => x.map(i128::from),
        ScalarValue::Int64(x) => x.map(i128::from),
        ScalarValue::Boolean(x) => x.map(i128::from),
        ScalarValue::Date32(x) => x.map(i128::from),
        ScalarValue::Decimal128(x, ..) => *x,
        ScalarValue::TimestampSecond(x, _)
        | ScalarValue::TimestampMillisecond(x, _)
        | ScalarValue::TimestampMicrosecond(x, _)
        | ScalarValue::TimestampNanosecond(x, _) => {
            let per = match t {
                ChType::DateTime64(p, _) => ticks_per_unit(*p),
                _ => 1,
            };
            x.map(|v| i128::from(v / per))
        }
        _ => return Err(mismatch(t, v)),
    };
    Ok(i)
}

/// Appends `v`, a non-`NULL` value of `t`, as ClickHouse's `serializeBinary`
/// writes it (a `Nullable(T)`: a `NULL` byte, then `T`'s form when not
/// `NULL`).
pub fn write_value(t: &ChType, v: &ScalarValue, out: &mut Vec<u8>) -> Result<(), ChError> {
    if let ChType::Nullable(inner) = t {
        if v.is_null() {
            out.push(1);
            return Ok(());
        }
        out.push(0);
        return write_value(inner, v, out);
    }
    if let ScalarValue::Dictionary(_, inner) = v {
        return write_value(t, inner, out);
    }
    match t {
        ChType::Float32 => match v {
            ScalarValue::Float32(Some(x)) => out.extend_from_slice(&x.to_le_bytes()),
            _ => return Err(mismatch(t, v)),
        },
        ChType::Float64 => match v {
            ScalarValue::Float64(Some(x)) => out.extend_from_slice(&x.to_le_bytes()),
            _ => return Err(mismatch(t, v)),
        },
        ChType::String => match v {
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)) => put_string(out, s.as_bytes()),
            ScalarValue::Binary(Some(b))
            | ScalarValue::LargeBinary(Some(b))
            | ScalarValue::BinaryView(Some(b)) => put_string(out, b),
            _ => return Err(mismatch(t, v)),
        },
        ChType::FixedString(n) => match v {
            ScalarValue::FixedSizeBinary(_, Some(b)) | ScalarValue::Binary(Some(b)) => {
                let n = *n as usize;
                out.extend_from_slice(&b[..b.len().min(n)]);
                out.extend(std::iter::repeat_n(0, n.saturating_sub(b.len())));
            }
            _ => return Err(mismatch(t, v)),
        },
        ChType::Uuid => match v {
            ScalarValue::FixedSizeBinary(16, Some(b)) => {
                out.extend(b[..8].iter().rev());
                out.extend(b[8..].iter().rev());
            }
            _ => return Err(mismatch(t, v)),
        },
        ChType::IPv6 => match v {
            ScalarValue::FixedSizeBinary(16, Some(b)) => out.extend_from_slice(b),
            _ => return Err(mismatch(t, v)),
        },
        ChType::Decimal { precision, .. } if *precision > 38 => match v {
            ScalarValue::Decimal256(Some(x), ..) => out.extend_from_slice(&x.to_le_bytes()),
            _ => return Err(mismatch(t, v)),
        },
        _ => {
            let width = fixed_width(t).ok_or_else(|| unsupported(t))?;
            let i = native_int(t, v)?.ok_or_else(|| mismatch(t, v))?;
            out.extend_from_slice(&i.to_le_bytes()[..width]);
        }
    }
    Ok(())
}

/// The value `bytes` (ClickHouse's memory form of `t`, as
/// [`fixed_width`] long) as a scalar in the engine's layout.
pub fn from_memory(t: &ChType, bytes: &[u8]) -> Result<ScalarValue, ChError> {
    let int = |signed: bool| -> i128 {
        let mut b = [0u8; 16];
        b[..bytes.len()].copy_from_slice(bytes);
        if signed && bytes.last().is_some_and(|x| x & 0x80 != 0) {
            for x in &mut b[bytes.len()..] {
                *x = 0xff;
            }
        }
        i128::from_le_bytes(b)
    };
    Ok(match t {
        ChType::UInt8 => ScalarValue::UInt8(Some(bytes[0])),
        ChType::Bool => ScalarValue::Boolean(Some(bytes[0] != 0)),
        ChType::UInt16 => ScalarValue::UInt16(Some(int(false) as u16)),
        ChType::UInt32 => ScalarValue::UInt32(Some(int(false) as u32)),
        ChType::IPv4 => ScalarValue::UInt32(Some(int(false) as u32)),
        ChType::UInt64 => ScalarValue::UInt64(Some(int(false) as u64)),
        ChType::Int8 | ChType::Enum8(_) => ScalarValue::Int8(Some(int(true) as i8)),
        ChType::Int16 | ChType::Enum16(_) => ScalarValue::Int16(Some(int(true) as i16)),
        ChType::Int32 => ScalarValue::Int32(Some(int(true) as i32)),
        ChType::Int64 | ChType::Interval(_) => ScalarValue::Int64(Some(int(true) as i64)),
        ChType::Float32 => ScalarValue::Float32(Some(f32::from_le_bytes(
            bytes.try_into().map_err(|_| eof())?,
        ))),
        ChType::Float64 => ScalarValue::Float64(Some(f64::from_le_bytes(
            bytes.try_into().map_err(|_| eof())?,
        ))),
        ChType::Date => ScalarValue::Date32(Some(int(false) as i32)),
        ChType::Date32 => ScalarValue::Date32(Some(int(true) as i32)),
        ChType::DateTime(tz) => ScalarValue::TimestampSecond(
            Some(int(false) as i64),
            tz.as_deref().map(std::sync::Arc::from),
        ),
        ChType::DateTime64(p, tz) => {
            let ticks = (int(true) as i64).wrapping_mul(ticks_per_unit(*p));
            let tz = tz.as_deref().map(std::sync::Arc::from);
            match time_unit(*p) {
                datafusion::arrow::datatypes::TimeUnit::Second => {
                    ScalarValue::TimestampSecond(Some(ticks), tz)
                }
                datafusion::arrow::datatypes::TimeUnit::Millisecond => {
                    ScalarValue::TimestampMillisecond(Some(ticks), tz)
                }
                datafusion::arrow::datatypes::TimeUnit::Microsecond => {
                    ScalarValue::TimestampMicrosecond(Some(ticks), tz)
                }
                datafusion::arrow::datatypes::TimeUnit::Nanosecond => {
                    ScalarValue::TimestampNanosecond(Some(ticks), tz)
                }
            }
        }
        ChType::Decimal { precision, scale } if *precision <= 38 => {
            ScalarValue::Decimal128(Some(int(true)), *precision, *scale as i8)
        }
        ChType::Decimal { precision, scale } => {
            let b: [u8; 32] = bytes.try_into().map_err(|_| eof())?;
            ScalarValue::Decimal256(Some(i256::from_le_bytes(b)), *precision, *scale as i8)
        }
        ChType::FixedString(n) => ScalarValue::FixedSizeBinary(*n as i32, Some(bytes.to_vec())),
        ChType::Uuid => {
            let mut b: Vec<u8> = bytes[..8].iter().rev().copied().collect();
            b.extend(bytes[8..].iter().rev());
            ScalarValue::FixedSizeBinary(16, Some(b))
        }
        ChType::IPv6 => ScalarValue::FixedSizeBinary(16, Some(bytes.to_vec())),
        other => return Err(unsupported(other)),
    })
}

/// Reads one value of `t` as [`write_value`] writes it.
pub fn read_value(t: &ChType, r: &mut Reader<'_>) -> Result<ScalarValue, ChError> {
    match t {
        ChType::Nullable(inner) => {
            if r.bool()? {
                super::super::null_scalar(inner).map_err(|e| ChError::logical_error(e.to_string()))
            } else {
                read_value(inner, r)
            }
        }
        ChType::String => {
            let b = r.string()?;
            Ok(ScalarValue::Utf8(Some(string(b)?)))
        }
        _ => {
            let width = fixed_width(t).ok_or_else(|| unsupported(t))?;
            from_memory(t, r.bytes(width)?)
        }
    }
}

/// `bytes` as a `String` value of the engine (UTF-8).
pub fn string(bytes: &[u8]) -> Result<String, ChError> {
    String::from_utf8(bytes.to_vec()).map_err(|_| {
        ChError::unsupported("A String in an aggregate function state that is not UTF-8")
    })
}

/// Whether the engine reads and writes values of `t` in states.
pub fn supported(t: &ChType) -> bool {
    match t {
        ChType::Nullable(inner) => supported(inner),
        ChType::String => true,
        other => fixed_width(other).is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varuint_round_trips() {
        for v in [0u64, 1, 127, 128, 300, 16_384, u64::MAX] {
            let mut out = Vec::new();
            put_varuint(&mut out, v);
            assert_eq!(Reader::new(&out).varuint().unwrap(), v);
        }
        for v in [0i64, -1, 1, -64, 64, i64::MIN, i64::MAX] {
            let mut out = Vec::new();
            put_varint(&mut out, v);
            assert_eq!(Reader::new(&out).varint().unwrap(), v);
        }
    }

    #[test]
    fn values_round_trip() {
        let cases = [
            (ChType::UInt16, ScalarValue::UInt16(Some(513)), "0102"),
            (ChType::Int8, ScalarValue::Int8(Some(-1)), "FF"),
            (ChType::Date, ScalarValue::Date32(Some(2)), "0200"),
            (
                ChType::DateTime64(3, None),
                ScalarValue::TimestampMillisecond(Some(1), None),
                "0100000000000000",
            ),
            (
                ChType::Decimal {
                    precision: 9,
                    scale: 2,
                },
                ScalarValue::Decimal128(Some(-2), 9, 2),
                "FEFFFFFF",
            ),
            (
                ChType::String,
                ScalarValue::Utf8(Some("ab".into())),
                "026162",
            ),
        ];
        for (t, v, hex) in cases {
            let mut out = Vec::new();
            write_value(&t, &v, &mut out).unwrap();
            let got: String = out.iter().map(|b| format!("{b:02X}")).collect();
            assert_eq!(got, hex, "{t}");
            assert_eq!(read_value(&t, &mut Reader::new(&out)).unwrap(), v, "{t}");
        }
    }
}
