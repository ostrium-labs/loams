//! `sum`'s state (`AggregateFunctionSum.h`): the running sum in its result's
//! native type, little-endian (`UInt64`, `Int64`, `Float64`, or a decimal's
//! 16 or 32 bytes).

use datafusion::arrow::datatypes::{DataType, i256};
use datafusion::common::ScalarValue;
use loams_house_types::ChError;

use super::Codec;
use super::codec::Reader;

/// `sum`'s codec over a partial state of the Arrow type `dt`.
#[derive(Debug)]
pub struct SumCodec {
    /// The sum's Arrow type.
    pub dt: DataType,
}

fn bad(state: &[ScalarValue]) -> ChError {
    ChError::logical_error(format!("sum's partial state {state:?}"))
}

impl Codec for SumCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        match state.first() {
            Some(ScalarValue::UInt64(v)) => out.extend_from_slice(&v.unwrap_or(0).to_le_bytes()),
            Some(ScalarValue::Int64(v)) => out.extend_from_slice(&v.unwrap_or(0).to_le_bytes()),
            Some(ScalarValue::Float64(v)) => {
                out.extend_from_slice(&v.unwrap_or(0.0).to_le_bytes());
            }
            Some(ScalarValue::Decimal128(v, ..)) => {
                out.extend_from_slice(&v.unwrap_or(0).to_le_bytes());
            }
            Some(ScalarValue::Decimal256(v, ..)) => {
                out.extend_from_slice(&v.unwrap_or(i256::ZERO).to_le_bytes());
            }
            _ => return Err(bad(state)),
        }
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        Ok(vec![match &self.dt {
            DataType::UInt64 => ScalarValue::UInt64(Some(r.u64()?)),
            DataType::Int64 => ScalarValue::Int64(Some(r.u64()? as i64)),
            DataType::Float64 => ScalarValue::Float64(Some(r.f64()?)),
            DataType::Decimal128(p, s) => {
                ScalarValue::Decimal128(Some(i128::from_le_bytes(r.array()?)), *p, *s)
            }
            DataType::Decimal256(p, s) => {
                ScalarValue::Decimal256(Some(i256::from_le_bytes(r.array()?)), *p, *s)
            }
            other => {
                return Err(ChError::logical_error(format!(
                    "sum's partial state of {other}"
                )));
            }
        }])
    }
}
