//! Aggregate states in ClickHouse's own serialisation (plan HE1 Task 29,
//! D1800): `-State` writes, and `-Merge` and `-MergeState` read, the bytes
//! ClickHouse's `IAggregateFunction::serialize` writes, for `count`, `sum`,
//! `min`, `max`, `any`, `anyLast`, `argMin`, `argMax`, `uniq`, `quantile`,
//! `quantiles`, `groupArray`, and (D1800 as amended 2026-12-05, for
//! Langfuse) `sumMap`, `maxMap` and `groupUniqArray` (`groupUniqArrayArray`),
//! the functions the gate applications store. Any other function's state is
//! `48`.
//!
//! Each of those functions has a [`Codec`] between its accumulator's partial
//! state (the engine's Arrow layout, [`Accumulator::state`]) and ClickHouse's
//! bytes, so `-State` is the function's own accumulator with its state
//! written at the end, and `-Merge` reads each row's bytes into a partial
//! state and merges it with the function's own `merge_batch`. Combinators
//! inside a state carry their own codecs: `-If` and `-Array` write the nested
//! state, `-Map` each key and its nested state ([`maps`]), the `Null`
//! combinator a presence flag where ClickHouse writes one
//! (`AggregateFunctionNull.cpp`). Where ClickHouse writes a hash container
//! in its iteration order (`-Map`'s `std::unordered_map`, `groupUniqArray`'s
//! hash set), [`order`] computes that order.
//!
//! `AggregateFunction` values are `Binary` in the engine's layout, with the
//! type (`AggregateFunction(uniq, String)`) in the field's metadata.

pub mod argminmax;
pub mod codec;
pub mod count;
pub mod finalize;
pub mod group_array;
pub mod group_uniq_array;
pub mod maps;
pub mod minmax;
pub mod order;
pub mod quantiles;
pub mod sum;
pub mod uniq;

use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, new_empty_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Accumulator;
use loams_house_sql::aggregates::{AggregateName, Combinator, Param};
use loams_house_types::ty::AggregateSpec;
use loams_house_types::{ChError, ChType};

use self::codec::Reader;
use super::registry::build;
use super::{Agg, AggRef, ch, conform};

/// Between an aggregate's partial state in the engine's layout (one value
/// per field of [`Agg::state`]) and ClickHouse's serialisation of it.
pub trait Codec: Debug + Send + Sync {
    /// Appends ClickHouse's serialisation of `state`.
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError>;

    /// Reads one serialised state as a partial state.
    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError>;

    /// ClickHouse's `returns_default_when_only_null` for the function, which
    /// decides whether the `Null` combinator writes its flag.
    fn returns_default_when_only_null(&self) -> bool {
        false
    }

    /// Whether ClickHouse's function takes `NULL`s itself with one argument
    /// (`count`'s `AggregateFunctionCountNotNullUnary`): no flag, the
    /// nested state as it is.
    fn own_null_adapter(&self) -> bool {
        false
    }

    /// The state's version, for the functions ClickHouse versions
    /// (`isVersioned`: the mapped-arrays `sumMap` and `maxMap`, version 1,
    /// `AggregateFunction(1, sumMap, …)`).
    fn version(&self) -> Option<u32> {
        None
    }
}

/// A shared codec.
pub type CodecRef = Arc<dyn Codec>;

/// The partial state of `uniq` and the quantiles: ClickHouse's state bytes,
/// and whether they are the engine's own partial state (R29.4) rather than a
/// state read by `-Merge`.
pub fn sketch_state() -> Vec<DataType> {
    vec![DataType::Binary, DataType::Boolean]
}

/// Whether row `i` of the sketch partial states `states` is one of the
/// engine's own partial states, which a pristine accumulator adopts as it
/// is: DataFusion's partial and final aggregation then writes the bytes one
/// pass does, as ClickHouse's single-threaded aggregation does. A state read
/// by `-Merge` is merged, as ClickHouse merges it.
pub fn adoptable(states: &[ArrayRef], i: usize) -> bool {
    states
        .get(1)
        .and_then(|a| a.as_boolean_opt())
        .is_some_and(|b| b.is_valid(i) && b.value(i))
}

/// `48`: a state the engine does not write or read.
pub fn no_state(function: &str) -> ChError {
    ChError::unsupported(format!(
        "The state of the aggregate function {function} (plan HE1 Task 29 writes ClickHouse's \
         states of count, sum, min, max, any, anyLast, argMin, argMax, uniq, quantile, \
         quantiles, groupArray, sumMap, maxMap and groupUniqArray)"
    ))
}

/// A parameter as ClickHouse prints it in a type (`0.5`, `1.`, `3`, `'x'`).
pub fn param_text(p: &Param) -> String {
    match p {
        Param::Float(v) if v.is_finite() && v.fract() == 0.0 && v.abs() < 1e15 => {
            format!("{}.", *v as i64)
        }
        Param::Float(v) => format!("{v}"),
        other => other.to_string(),
    }
}

/// The `AggregateFunction` type of `name`'s state over `args`, of version
/// `version` when ClickHouse versions the state.
pub fn state_type(name: &AggregateName, args: &[ChType], version: Option<u32>) -> ChType {
    ChType::AggregateFunction(AggregateSpec {
        version,
        function: name.function(),
        params: name.params.iter().map(param_text).collect(),
        args: args.to_vec(),
    })
}

/// A one-row array of `v`, as the field type `dt`.
fn one(v: &ScalarValue, dt: &DataType) -> Result<ArrayRef> {
    conform(v.to_array()?, dt)
}

/// The partial states `rows` (each one value per field of `types`) as
/// columns.
pub(crate) fn columns(rows: &[Vec<ScalarValue>], types: &[DataType]) -> Result<Vec<ArrayRef>> {
    types
        .iter()
        .enumerate()
        .map(|(i, dt)| {
            if rows.is_empty() {
                return Ok(new_empty_array(dt));
            }
            let parts = rows
                .iter()
                .map(|r| one(&r[i], dt))
                .collect::<Result<Vec<_>>>()?;
            let refs: Vec<&dyn Array> = parts.iter().map(|a| a.as_ref()).collect();
            Ok(datafusion::arrow::compute::concat(&refs)?)
        })
        .collect()
}

/// `-State` (`AggregateFunctionState.h`): the nested function's state,
/// serialised as ClickHouse does.
pub fn state(inner: &AggregateName, args: &[ChType]) -> Result<AggRef, ChError> {
    let nested = build(inner, args)?;
    let codec = nested.codec().ok_or_else(|| no_state(&inner.function()))?;
    // `fMergeState(x)` keeps `x`'s state type (`uniqMergeState` of
    // `AggregateFunction(uniq, UInt64)` is that type).
    let result = match (inner.combinators.first(), args) {
        (Some(Combinator::Merge), [t @ ChType::AggregateFunction(_)]) => t.clone(),
        _ => state_type(inner, args, codec.version()),
    };
    Ok(Arc::new(StateWrap {
        nested,
        codec,
        result,
    }))
}

#[derive(Debug)]
struct StateWrap {
    nested: AggRef,
    codec: CodecRef,
    result: ChType,
}

impl Agg for StateWrap {
    fn result(&self) -> &ChType {
        &self.result
    }

    fn state(&self) -> Vec<DataType> {
        self.nested.state()
    }

    fn accumulator(&self) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(StateAcc {
            nested: self.nested.accumulator()?,
            codec: self.codec.clone(),
        }))
    }

    fn default_when_only_null(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct StateAcc {
    nested: Box<dyn Accumulator>,
    codec: CodecRef,
}

impl Accumulator for StateAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.nested.update_batch(values)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let state = self.nested.state()?;
        let mut out = Vec::new();
        self.codec.write(&state, &mut out).map_err(ch)?;
        Ok(ScalarValue::Binary(Some(out)))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.nested.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.nested.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.nested.merge_batch(states)
    }
}

/// The name a state's function is merged under: ClickHouse's
/// `haveSameStateRepresentation` lets `quantile`, `quantiles` and `median`
/// read each other's states (`GatherFunctionQuantileData::toFusedNameOrSelf`).
fn fused(function: &str) -> &str {
    match function {
        "quantile" | "quantiles" => "quantiles",
        "quantileExact" | "quantilesExact" => "quantilesExact",
        other => other,
    }
}

/// `-Merge` (`AggregateFunctionMerge.cpp`): its one argument is an
/// `AggregateFunction` state of the nested function, which it merges.
pub fn merge(inner: &AggregateName, args: &[ChType]) -> Result<AggRef, ChError> {
    let [arg] = args else {
        return Err(ChError::number_of_arguments_doesnt_match(
            "Incorrect number of arguments for aggregate function with Merge suffix",
        ));
    };
    let ChType::AggregateFunction(spec) = arg else {
        return Err(ChError::illegal_type_of_argument(format!(
            "Illegal type {arg} of argument for aggregate function with Merge suffix. It must be \
             AggregateFunction(...)"
        )));
    };
    let wanted = inner.function();
    if spec.function != wanted && fused(&spec.function) != fused(&wanted) {
        return Err(ChError::illegal_type_of_argument(format!(
            "Illegal type {arg} of argument for aggregate function with Merge suffix because it \
             corresponds to different aggregate function: {} instead of {wanted}",
            spec.function
        )));
    }
    let nested = build(inner, &spec.args)?;
    let codec = nested.codec().ok_or_else(|| no_state(&spec.function))?;
    Ok(Arc::new(MergeWrap { nested, codec }))
}

#[derive(Debug)]
struct MergeWrap {
    nested: AggRef,
    codec: CodecRef,
}

impl Agg for MergeWrap {
    fn result(&self) -> &ChType {
        self.nested.result()
    }

    fn state(&self) -> Vec<DataType> {
        self.nested.state()
    }

    fn accumulator(&self) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(MergeAcc {
            nested: self.nested.accumulator()?,
            codec: self.codec.clone(),
            types: self.nested.state(),
        }))
    }

    fn default_when_only_null(&self) -> bool {
        self.nested.default_when_only_null()
    }

    fn codec(&self) -> Option<CodecRef> {
        Some(self.codec.clone())
    }
}

#[derive(Debug)]
struct MergeAcc {
    nested: Box<dyn Accumulator>,
    codec: CodecRef,
    types: Vec<DataType>,
}

/// Reads one serialised state with `codec`.
pub fn read_state(codec: &dyn Codec, bytes: &[u8]) -> Result<Vec<ScalarValue>, ChError> {
    let mut r = Reader::new(bytes);
    codec.read(&mut r)
}

impl Accumulator for MergeAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let a = &values[0];
        let mut rows = Vec::new();
        match a.data_type() {
            DataType::Binary => {
                let b = a.as_binary::<i32>();
                for i in 0..b.len() {
                    if b.is_valid(i) {
                        rows.push(read_state(self.codec.as_ref(), b.value(i)).map_err(ch)?);
                    }
                }
            }
            DataType::LargeBinary => {
                let b = a.as_binary::<i64>();
                for i in 0..b.len() {
                    if b.is_valid(i) {
                        rows.push(read_state(self.codec.as_ref(), b.value(i)).map_err(ch)?);
                    }
                }
            }
            DataType::BinaryView => {
                let b = a.as_binary_view();
                for i in 0..b.len() {
                    if b.is_valid(i) {
                        rows.push(read_state(self.codec.as_ref(), b.value(i)).map_err(ch)?);
                    }
                }
            }
            other => {
                return Err(ch(ChError::logical_error(format!(
                    "An AggregateFunction column laid out as {other}"
                ))));
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        let cols = columns(&rows, &self.types)?;
        self.nested.merge_batch(&cols)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.nested.evaluate()
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.nested.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.nested.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.nested.merge_batch(states)
    }
}

/// The `Null` combinator's codec (`AggregateFunctionNullBase::serialize`):
/// its presence flag where ClickHouse writes one, then the nested state when
/// a row was seen.
#[derive(Debug)]
pub struct NullCodec {
    /// Whether the flag is written.
    pub flag: bool,
    /// The nested function's codec.
    pub nested: CodecRef,
    /// The nested function's empty partial state (for an unseen flag).
    pub empty: Vec<ScalarValue>,
}

impl NullCodec {
    /// The codec of the `Null` combinator over `nested` (`arity` arguments,
    /// the nested result `result`), as `AggregateFunctionCombinatorNull`
    /// chooses its adapter; `None` when the nested function has no codec.
    pub fn of(nested: &AggRef, arity: usize, result: &ChType) -> Option<CodecRef> {
        let codec = nested.codec()?;
        if arity == 1 && codec.own_null_adapter() {
            return Some(Arc::new(OwnNullCodec { nested: codec }));
        }
        let default = codec.returns_default_when_only_null();
        let nullable = !default && super::can_be_inside_nullable(result);
        let flag = arity > 1 || nullable || default;
        let empty = nested.accumulator().ok()?.state().ok()?;
        Some(Arc::new(NullCodec {
            flag,
            nested: codec,
            empty,
        }))
    }
}

impl Codec for NullCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        let seen = matches!(state.first(), Some(ScalarValue::Boolean(Some(true))));
        if self.flag {
            out.push(u8::from(seen));
        }
        if seen {
            self.nested.write(&state[1..], out)?;
        }
        Ok(())
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let seen = if self.flag { r.bool()? } else { !r.at_end() };
        let mut s = vec![ScalarValue::Boolean(Some(seen))];
        if seen {
            s.extend(self.nested.read(r)?);
        } else {
            s.extend(self.empty.iter().cloned());
        }
        Ok(s)
    }

    fn version(&self) -> Option<u32> {
        self.nested.version()
    }
}

/// `count`'s own `NULL` adapter: the nested count, no flag.
#[derive(Debug)]
struct OwnNullCodec {
    nested: CodecRef,
}

impl Codec for OwnNullCodec {
    fn write(&self, state: &[ScalarValue], out: &mut Vec<u8>) -> Result<(), ChError> {
        self.nested.write(&state[1..], out)
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Vec<ScalarValue>, ChError> {
        let nested = self.nested.read(r)?;
        let seen = !matches!(nested.first(), Some(ScalarValue::UInt64(Some(0))));
        let mut s = vec![ScalarValue::Boolean(Some(seen))];
        s.extend(nested);
        Ok(s)
    }

    fn version(&self) -> Option<u32> {
        self.nested.version()
    }
}

/// The bytes ClickHouse holds once it has read the stored state `raw` of
/// `spec`: reading deserialises it, inserting a hash container's entries in
/// the order stored, which can reorder them (R29.10: `-Map`'s keys,
/// `groupUniqArray`'s values), and `hex`, `-Merge` and `finalizeAggregation`
/// then see that order. A reader of raw states from storage (Task 39's lake
/// reads of chDB-written tables) passes them through this; states written in
/// the same query, and states seeded from ClickHouse's `hex(state)` (R29.8),
/// are already in that form.
///
/// # Errors
///
/// A state the engine does not read (`48`) or that does not decode.
pub fn deserialized(spec: &AggregateSpec, raw: &[u8]) -> Result<Vec<u8>, ChError> {
    let (_, codec) = of_spec(spec)?;
    let state = read_state(codec.as_ref(), raw)?;
    let mut out = Vec::new();
    codec.write(&state, &mut out)?;
    Ok(out)
}

/// Builds the function a state column of `spec` holds (its function,
/// parameters and argument types), for `finalizeAggregation` and reads.
///
/// # Errors
///
/// A function the engine does not have, or whose state it does not read.
pub fn of_spec(spec: &AggregateSpec) -> Result<(AggRef, CodecRef), ChError> {
    let params = spec
        .params
        .iter()
        .map(|p| {
            loams_house_sql::aggregates::number(p)
                .or_else(|| {
                    p.strip_prefix('\'')
                        .and_then(|s| s.strip_suffix('\''))
                        .map(|s| Param::String(s.to_string()))
                })
                .ok_or_else(|| no_state(&spec.function))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (base, combinators) =
        loams_house_sql::aggregates::split(&spec.function).ok_or_else(|| {
            ChError::unknown_function(format!("Unknown aggregate function {}", spec.function))
        })?;
    let name = AggregateName {
        base,
        combinators,
        params,
    };
    let agg = build(&name, &spec.args)?;
    let codec = agg.codec().ok_or_else(|| no_state(&spec.function))?;
    Ok((agg, codec))
}
