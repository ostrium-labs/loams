//! `groupArray`'s state (`AggregateFunctionGroupArray.cpp`): the count as a
//! `VarUInt`, then the values. Numbers, `Bool`, enums, `Date`, `DateTime` and
//! `IPv4` are their bytes in memory (`GroupArrayNumericImpl`); a `String` its
//! length and bytes (`GroupArrayNodeString`); any other type its bytes in
//! memory with their length before them (`GroupArrayNodeGeneral`).

use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use loams_house_types::{ChError, ChType};

use super::Codec;
use super::codec::{
    Reader, fixed_width, from_memory, put_string, put_varuint, read_value, write_value,
};

/// Whether `groupArray` keeps `t` in `GroupArrayNumericImpl`.
fn numeric(t: &ChType) -> bool {
    matches!(
        t,
        ChType::UInt8
            | ChType::UInt16
            | ChType::UInt32
            | ChType::UInt64
            | ChType::Int8
            | ChType::Int16
            | ChType::Int32
            | ChType::Int64
            | ChType::Float32
            | ChType::Float64
            | ChType::Bool
            | ChType::Enum8(_)
            | ChType::Enum16(_)
            | ChType::Date
            | ChType::DateTime(_)
            | ChType::IPv4
    )
}

/// Whether the engine writes `groupArray`'s state of `t`.
pub fn supported(t: &ChType) -> bool {
    *t == ChType::String || fixed_width(t).is_some()
}

/// `groupArray`'s codec of values of `t`; the partial state is a list.
#[derive(Debug)]
pub struct GroupArrayCodec {
    /// The values' type.
    pub t: ChType,
    /// The partial state's list type.
    pub dt: DataType,
}

impl Codec for GroupArrayCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let values = match state.first() {
            Some(ScalarValue::List(l)) if !l.is_null(0) => l.value(0),
            Some(ScalarValue::List(_)) => {
                put_varuint(out, 0);
                return Ok(());
            }
            other => {
                return Err(ChError::logical_error(format!(
                    "groupArray's partial state {other:?}"
                )));
            }
        };
        put_varuint(out, values.len() as u64);
        let width = fixed_width(&self.t);
        for i in 0..values.len() {
            let v = ScalarValue::try_from_array(&values, i)
                .map_err(|e| ChError::logical_error(e.to_string()))?;
            if self.t == ChType::String || numeric(&self.t) {
                write_value(&self.t, &v, out)?;
            } else {
                let mut bytes = Vec::new();
                write_value(&self.t, &v, &mut bytes)?;
                debug_assert_eq!(Some(bytes.len()), width);
                put_string(out, &bytes);
            }
        }
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let n = r.varuint()?;
        let mut values = Vec::with_capacity(n.min(1 << 16) as usize);
        for _ in 0..n {
            let v = if self.t == ChType::String || numeric(&self.t) {
                read_value(&self.t, r)?
            } else {
                from_memory(&self.t, r.string()?)?
            };
            values.push(v);
        }
        let DataType::List(item) = &self.dt else {
            return Err(ChError::logical_error("groupArray's state is not a list"));
        };
        let array = if values.is_empty() {
            datafusion::arrow::array::new_empty_array(item.data_type())
        } else {
            ScalarValue::iter_to_array(values).map_err(|e| ChError::logical_error(e.to_string()))?
        };
        let list = super::super::list_scalar(array, item)
            .map_err(|e| ChError::logical_error(e.to_string()))?;
        Ok(vec![list])
    }
}
