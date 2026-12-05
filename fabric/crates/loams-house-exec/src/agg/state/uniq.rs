//! `uniq`'s state: `UniquesHashSet::write`'s bytes (the skip degree, the
//! count as a `VarUInt`, then the 32-bit hashes, a zero hash first, the rest
//! in the table's order). The accumulator's partial state is those bytes.

use datafusion::common::ScalarValue;
use loams_house_types::ChError;

use super::Codec;
use super::codec::Reader;
use crate::agg::uniq::UniquesHashSet;

/// `uniq`'s codec.
#[derive(Debug)]
pub struct UniqCodec;

impl Codec for UniqCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        match state.first() {
            Some(ScalarValue::Binary(Some(b))) => {
                out.extend_from_slice(b);
                Ok(())
            }
            other => Err(ChError::logical_error(format!(
                "uniq's partial state {other:?}"
            ))),
        }
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let start = r.position();
        UniquesHashSet::skip(r)?;
        Ok(vec![
            ScalarValue::Binary(Some(r.since(start).to_vec())),
            ScalarValue::Boolean(Some(false)),
        ])
    }

    fn returns_default_when_only_null(&self) -> bool {
        true
    }
}
