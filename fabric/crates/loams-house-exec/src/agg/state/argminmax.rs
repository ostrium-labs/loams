//! The states of `argMin` and `argMax` (`AggregateFunctionsArgMinArgMax.cpp`):
//! the result's single value, then the compared value's, each as `min`'s
//! state writes it.

use datafusion::common::ScalarValue;
use loams_house_types::{ChError, ChType};

use super::Codec;
use super::codec::Reader;
use super::minmax::{absent, read_single, write_single};

/// The codec of `argMin(v, k)` and `argMax(v, k)`: the partial state is
/// `[v, k]`, `k` `NULL` when nothing was seen.
#[derive(Debug)]
pub struct ArgPickCodec {
    /// The result's type.
    pub value: ChType,
    /// The compared value's type.
    pub key: ChType,
}

impl Codec for ArgPickCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let has = state.get(1).is_some_and(|k| !k.is_null());
        if !has {
            write_single(&self.value, None, out)?;
            return write_single(&self.key, None, out);
        }
        write_single(&self.value, state.first(), out)?;
        write_single(&self.key, state.get(1), out)
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let v = read_single(&self.value, r)?;
        let k = read_single(&self.key, r)?;
        if v.is_some() != k.is_some() {
            return Err(super::codec::incorrect(
                "Invalid state of argMin/argMax: the result and the value disagree on presence",
            ));
        }
        Ok(vec![
            match v {
                Some(v) => v,
                None => absent(&self.value)?,
            },
            match k {
                Some(k) => k,
                None => absent(&self.key)?,
            },
        ])
    }
}
