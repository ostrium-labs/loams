//! The state of `quantile` and `quantiles` (`ReservoirSampler::write`): the
//! sample size and the count of values as `UInt64`s, the random generator's
//! text (`pcg32_fast`: multiplier, increment and state), then the samples in
//! their type's memory form, in reservoir order. The accumulator's partial
//! state is those bytes.

use datafusion::common::ScalarValue;
use loams_house_types::ChError;

use super::Codec;
use super::codec::Reader;

/// The reservoir's codec for samples `width` bytes wide.
#[derive(Debug)]
pub struct ReservoirCodec {
    /// A sample's width in bytes.
    pub width: usize,
    /// ClickHouse's `returns_default_when_only_null` (`quantiles`: yes,
    /// `quantile`: no).
    pub returns_default: bool,
}

impl Codec for ReservoirCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        match state.first() {
            Some(ScalarValue::Binary(Some(b))) => {
                out.extend_from_slice(b);
                Ok(())
            }
            other => Err(ChError::logical_error(format!(
                "quantile's partial state {other:?}"
            ))),
        }
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let start = r.position();
        let sample_count = r.u64()?;
        let total = r.u64()?;
        r.string()?;
        let n = usize::try_from(sample_count.min(total))
            .ok()
            .and_then(|n| n.checked_mul(self.width))
            .ok_or_else(super::codec::eof)?;
        r.bytes(n)?;
        Ok(vec![
            ScalarValue::Binary(Some(r.since(start).to_vec())),
            ScalarValue::Boolean(Some(false)),
        ])
    }

    fn returns_default_when_only_null(&self) -> bool {
        self.returns_default
    }
}
