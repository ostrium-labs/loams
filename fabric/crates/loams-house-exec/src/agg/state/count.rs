//! `count`'s state (`AggregateFunctionCount.h`): the count as a `VarUInt`.

use datafusion::common::ScalarValue;
use loams_house_types::ChError;

use super::Codec;
use super::codec::{Reader, put_varuint};

/// `count`'s codec; its partial state is one `UInt64`.
#[derive(Debug)]
pub struct CountCodec;

impl Codec for CountCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let n = match state.first() {
            Some(ScalarValue::UInt64(v)) => v.unwrap_or(0),
            other => {
                return Err(ChError::logical_error(format!(
                    "count's partial state {other:?}"
                )));
            }
        };
        put_varuint(out, n);
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        Ok(vec![ScalarValue::UInt64(Some(r.varuint()?))])
    }

    fn returns_default_when_only_null(&self) -> bool {
        true
    }

    fn own_null_adapter(&self) -> bool {
        true
    }
}
