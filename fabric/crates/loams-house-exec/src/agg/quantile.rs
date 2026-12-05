//! `quantile*` and `quantiles*` (plan HE1 Task 29), ported from ClickHouse's
//! `AggregateFunctionQuantile.h`, `ReservoirSampler.h`, `QuantileExact.h`,
//! `QuantilesCommon.h`, `DDSketch.h` and `DDSketch/` (`src/
//! AggregateFunctions`, Apache-2.0; see `NOTICE`).
//!
//! * `quantile`, `quantiles` and `median` keep ClickHouse's reservoir: the
//!   first 8 192 values, then each later value replaces a random sample with
//!   the probability `8192 / n`, drawn from `pcg32_fast` seeded with 123456.
//!   The level's value is interpolated between the two nearest samples. Up to
//!   8 192 values the answer is exact; above, it depends on the order the
//!   values arrive in, as on ClickHouse. The state is ClickHouse's bytes.
//! * `quantileExact` and `quantilesExact`: the value at `level × n` of the
//!   sorted values; `quantileExactInclusive` and `quantilesExactInclusive`
//!   interpolate as R-7 does.
//! * `quantileDD` and `quantilesDD`: DDSketch with logarithmic bins of the
//!   relative accuracy given as the first parameter.
//!
//! A number argument gives a `Float64` (the exact family keeps the
//! argument's type); `Date` and `DateTime` keep their type (the interpolated
//! value truncated), decimals and `DateTime64` too (interpolated exactly).

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Float64Type, Int32Type, Int64Type, UInt64Type, i256,
};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Accumulator;
use loams_house_sql::aggregates::Param;
use loams_house_types::arrow::ticks_per_unit;
use loams_house_types::{ChError, ChType};

use super::state::CodecRef;
use super::state::codec::{Reader, from_memory, put_string};
use super::{Agg, AggRef, ch, item_field, list_scalar};

/// The reservoir's size (`DEFAULT_SAMPLE_COUNT`).
pub const SAMPLE_COUNT: u64 = 8192;

const PCG_MULTIPLIER: u64 = 6_364_136_223_846_793_005;

/// A quantile function's algorithm.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Family {
    /// `quantile`, `quantiles`: the reservoir.
    Reservoir,
    /// `quantileExact`, `quantilesExact`.
    Exact,
    /// `quantileExactInclusive`, `quantilesExactInclusive`.
    ExactInclusive,
    /// `quantileDD`, `quantilesDD`.
    Dd,
}

/// The family and whether it returns many levels, for a canonical name.
pub fn family(base: &str) -> Option<(Family, bool)> {
    Some(match base {
        "quantile" => (Family::Reservoir, false),
        "quantiles" => (Family::Reservoir, true),
        "quantileExact" => (Family::Exact, false),
        "quantilesExact" => (Family::Exact, true),
        "quantileExactInclusive" => (Family::ExactInclusive, false),
        "quantilesExactInclusive" => (Family::ExactInclusive, true),
        "quantileDD" => (Family::Dd, false),
        "quantilesDD" => (Family::Dd, true),
        _ => return None,
    })
}

/// How the argument is kept in memory (ClickHouse's `Value`).
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    /// `Decimal(p, s)` of 4, 8 or 16 bytes, or `DateTime64` (8).
    Dec(usize),
}

impl Kind {
    fn width(self) -> usize {
        match self {
            Self::U8 | Self::I8 => 1,
            Self::U16 | Self::I16 => 2,
            Self::U32 | Self::I32 | Self::F32 => 4,
            Self::U64 | Self::I64 | Self::F64 => 8,
            Self::Dec(w) => w,
        }
    }

    fn float(self) -> bool {
        matches!(self, Self::F32 | Self::F64)
    }

    fn signed(self) -> bool {
        matches!(
            self,
            Self::I8 | Self::I16 | Self::I32 | Self::I64 | Self::Dec(_)
        )
    }
}

/// What the function answers for the argument's type.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Out {
    /// `Float64`.
    Float,
    /// The argument's type, the interpolated value truncated (`Date`,
    /// `DateTime`).
    Truncated,
    /// The argument's type, interpolated exactly (decimals, `DateTime64`).
    Decimal,
    /// The argument's type, a sample as it is (the exact family).
    Same,
}

fn illegal(t: &ChType, function: &str) -> ChError {
    ChError::illegal_type_of_argument(format!(
        "Illegal type {t} of argument for aggregate function {function}"
    ))
}

/// The kind an argument of `t` is kept as, if the family takes it.
fn kind(t: &ChType, family: Family, function: &str) -> Result<(Kind, bool), ChError> {
    // `true`: a number (`FOR_BASIC_NUMERIC_TYPES`), so `float_return`.
    let k = match t {
        ChType::UInt8 | ChType::Bool => (Kind::U8, true),
        ChType::UInt16 => (Kind::U16, true),
        ChType::UInt32 => (Kind::U32, true),
        ChType::UInt64 => (Kind::U64, true),
        ChType::Int8 => (Kind::I8, true),
        ChType::Int16 => (Kind::I16, true),
        ChType::Int32 => (Kind::I32, true),
        ChType::Int64 => (Kind::I64, true),
        ChType::Float32 => (Kind::F32, true),
        ChType::Float64 => (Kind::F64, true),
        ChType::Date => (Kind::U16, false),
        ChType::DateTime(_) => (Kind::U32, false),
        ChType::Decimal { precision, .. }
            if matches!(family, Family::Reservoir | Family::Exact) && *precision <= 38 =>
        {
            (
                Kind::Dec(super::state::codec::decimal_width(*precision)),
                false,
            )
        }
        ChType::DateTime64(..) if matches!(family, Family::Reservoir | Family::Exact) => {
            (Kind::Dec(8), false)
        }
        ChType::Decimal { .. } if matches!(family, Family::Reservoir | Family::Exact) => {
            return Err(ChError::unsupported(format!("{function} of {t}")));
        }
        other => return Err(illegal(other, function)),
    };
    Ok(k)
}

/// The levels from the parameters (`QuantileLevels`).
fn levels(params: &[Param], many: bool, function: &str) -> Result<Vec<f64>, ChError> {
    if params.is_empty() {
        if many {
            return Err(ChError::number_of_arguments_doesnt_match(
                "Aggregate function for calculation of multiple quantiles require at least one \
                 parameter",
            ));
        }
        return Ok(vec![0.5]);
    }
    if !many && params.len() > 1 {
        return Err(ChError::number_of_arguments_doesnt_match(format!(
            "Aggregate function {function} requires one level parameter or less"
        )));
    }
    params
        .iter()
        .map(|p| {
            let level = match p {
                Param::UInt(v) => *v as f64,
                Param::Int(v) => *v as f64,
                Param::Float(v) => *v,
                Param::String(_) => {
                    return Err(ChError::cannot_convert_type(
                        "Cannot convert String to Float64",
                    ));
                }
            };
            if level.is_nan() || !(0.0..=1.0).contains(&level) {
                return Err(ChError {
                    code: 12,
                    name: "PARAMETER_OUT_OF_BOUND",
                    message: "Quantile level is out of range [0..1]".into(),
                });
            }
            Ok(level)
        })
        .collect()
}

/// A quantile function of `base` (canonical) with `params` over `args`.
pub fn quantile(base: &str, params: &[Param], args: &[ChType]) -> Result<AggRef, ChError> {
    let Some((family, many)) = family(base) else {
        return Err(ChError::unsupported(format!(
            "The aggregate function {base} (plan HE1 Task 29 has quantile, quantiles, \
             quantileExact, quantilesExact, quantileExactInclusive, quantilesExactInclusive, \
             quantileDD and quantilesDD)"
        )));
    };
    let mut params = params;
    let mut accuracy = 0.01;
    if family == Family::Dd {
        let Some((first, rest)) = params.split_first() else {
            return Err(ChError::number_of_arguments_doesnt_match(format!(
                "Aggregate function {base} requires at least one param"
            )));
        };
        let Param::Float(ra) = first else {
            return Err(ChError::illegal_type_of_argument(format!(
                "Aggregate function {base} requires relative accuracy parameter with Float64 type"
            )));
        };
        if *ra <= 0.0 || *ra >= 1.0 || ra.is_nan() {
            return Err(ChError::bad_arguments(format!(
                "Aggregate function {base} requires relative accuracy parameter with value \
                 between 0 and 1 but is {ra}"
            )));
        }
        if *ra < 1e-6 {
            return Err(ChError::bad_arguments(format!(
                "Aggregate function {base} requires relative accuracy parameter with value \
                 greater than 1e-6 but is {ra}"
            )));
        }
        accuracy = *ra;
        params = rest;
    }
    let levels = levels(params, many, base)?;
    let [t] = args else {
        if args.is_empty() {
            return Err(ChError {
                code: 35,
                name: "TOO_FEW_ARGUMENTS_FOR_FUNCTION",
                message: format!("Aggregate function {base} requires at least one argument"),
            });
        }
        return Err(ChError::number_of_arguments_doesnt_match(format!(
            "Aggregate function {base} requires single argument"
        )));
    };
    let (kind, number) = kind(t, family, base)?;
    let out = match family {
        Family::Exact => Out::Same,
        Family::ExactInclusive => Out::Float,
        _ if number => Out::Float,
        _ if matches!(kind, Kind::Dec(_)) => Out::Decimal,
        _ => Out::Truncated,
    };
    let elem = if out == Out::Float {
        ChType::Float64
    } else {
        t.clone()
    };
    let result = if many {
        ChType::Array(Box::new(elem.clone()))
    } else {
        elem.clone()
    };
    Ok(Arc::new(Quantile {
        family,
        many,
        levels,
        accuracy,
        arg: t.clone(),
        kind,
        out,
        elem,
        result,
    }))
}

#[derive(Debug)]
struct Quantile {
    family: Family,
    many: bool,
    levels: Vec<f64>,
    accuracy: f64,
    arg: ChType,
    kind: Kind,
    out: Out,
    elem: ChType,
    result: ChType,
}

impl Agg for Quantile {
    fn result(&self) -> &ChType {
        &self.result
    }

    fn state(&self) -> Vec<DataType> {
        super::state::sketch_state()
    }

    fn accumulator(&self) -> Result<Box<dyn Accumulator>> {
        let data = match self.family {
            Family::Reservoir => Data::Reservoir(Reservoir::new(self.kind)),
            Family::Exact | Family::ExactInclusive => Data::Exact(Samples::new(self.kind)),
            Family::Dd => Data::Dd(Dd::new(self.accuracy)),
        };
        Ok(Box::new(QuantileAcc {
            spec: Spec {
                family: self.family,
                many: self.many,
                levels: self.levels.clone(),
                arg: self.arg.clone(),
                kind: self.kind,
                out: self.out,
                elem: self.elem.clone(),
            },
            data,
        }))
    }

    fn default_when_only_null(&self) -> bool {
        self.many
    }

    fn codec(&self) -> Option<CodecRef> {
        (self.family == Family::Reservoir).then(|| {
            Arc::new(super::state::quantiles::ReservoirCodec {
                width: self.kind.width(),
                returns_default: self.many,
            }) as CodecRef
        })
    }
}

#[derive(Debug)]
struct Spec {
    family: Family,
    many: bool,
    levels: Vec<f64>,
    arg: ChType,
    kind: Kind,
    out: Out,
    elem: ChType,
}

/// Values in memory: integers (and decimals, dates) as `i128`, floats as
/// `f64` (a `Float32` exactly).
#[derive(Debug, Clone)]
enum Samples {
    I(Vec<i128>),
    F(Vec<f64>),
}

impl Samples {
    fn new(kind: Kind) -> Self {
        if kind.float() {
            Self::F(Vec::new())
        } else {
            Self::I(Vec::new())
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::I(v) => v.len(),
            Self::F(v) => v.len(),
        }
    }

    fn sorted(&self) -> Self {
        match self {
            Self::I(v) => {
                let mut v = v.clone();
                v.sort_unstable();
                Self::I(v)
            }
            Self::F(v) => {
                let mut v = v.clone();
                v.sort_unstable_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                Self::F(v)
            }
        }
    }

    fn as_f64(&self, i: usize) -> f64 {
        match self {
            Self::I(v) => v[i] as f64,
            Self::F(v) => v[i],
        }
    }

    fn write(&self, kind: Kind, out: &mut Vec<u8>, n: usize) {
        match self {
            Self::I(v) => {
                for x in &v[..n] {
                    out.extend_from_slice(&x.to_le_bytes()[..kind.width()]);
                }
            }
            Self::F(v) => {
                for x in &v[..n] {
                    if kind == Kind::F32 {
                        out.extend_from_slice(&(*x as f32).to_le_bytes());
                    } else {
                        out.extend_from_slice(&x.to_le_bytes());
                    }
                }
            }
        }
    }

    fn read(kind: Kind, r: &mut Reader<'_>, n: usize) -> Result<Self, ChError> {
        let w = kind.width();
        let bytes = r.bytes(n.checked_mul(w).ok_or_else(super::state::codec::eof)?)?;
        Ok(if kind.float() {
            Self::F(
                bytes
                    .chunks_exact(w)
                    .map(|c| {
                        if w == 4 {
                            f64::from(f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                        } else {
                            f64::from_le_bytes(c.try_into().unwrap_or([0; 8]))
                        }
                    })
                    .collect(),
            )
        } else {
            Self::I(
                bytes
                    .chunks_exact(w)
                    .map(|c| {
                        let mut b = [0u8; 16];
                        b[..w].copy_from_slice(c);
                        if kind.signed() && c[w - 1] & 0x80 != 0 {
                            for x in &mut b[w..] {
                                *x = 0xff;
                            }
                        }
                        i128::from_le_bytes(b)
                    })
                    .collect(),
            )
        })
    }

    fn append(&mut self, other: &Self) {
        match (self, other) {
            (Self::I(a), Self::I(b)) => a.extend_from_slice(b),
            (Self::F(a), Self::F(b)) => a.extend_from_slice(b),
            _ => {}
        }
    }
}

/// The argument's values in memory (`NULL`s never reach here).
fn values(t: &ChType, kind: Kind, a: &ArrayRef) -> Result<Samples> {
    if kind.float() {
        let f = cast(a, &DataType::Float64)?;
        // A `Float32` widens exactly; NaNs are skipped by the callers.
        return Ok(Samples::F(
            f.as_primitive::<Float64Type>().values().to_vec(),
        ));
    }
    let v: Vec<i128> = match t {
        ChType::Decimal { .. } => a
            .as_primitive_opt::<Decimal128Type>()
            .ok_or_else(|| {
                ch(ChError::logical_error(
                    "A decimal not laid out as Decimal128",
                ))
            })?
            .values()
            .to_vec(),
        ChType::DateTime64(p, _) => {
            let i = cast(a, &DataType::Int64)?;
            let per = ticks_per_unit(*p);
            i.as_primitive::<Int64Type>()
                .values()
                .iter()
                .map(|v| i128::from(v / per))
                .collect()
        }
        ChType::Date => {
            let i = cast(a, &DataType::Int32)?;
            i.as_primitive::<Int32Type>()
                .values()
                .iter()
                .map(|v| i128::from(*v as u16))
                .collect()
        }
        ChType::DateTime(_) => {
            let i = cast(a, &DataType::Int64)?;
            i.as_primitive::<Int64Type>()
                .values()
                .iter()
                .map(|v| i128::from(*v as u32))
                .collect()
        }
        ChType::UInt64 => {
            let i = cast(a, &DataType::UInt64)?;
            i.as_primitive::<UInt64Type>()
                .values()
                .iter()
                .map(|v| i128::from(*v))
                .collect()
        }
        _ => {
            let i = cast(a, &DataType::Int64)?;
            i.as_primitive::<Int64Type>()
                .values()
                .iter()
                .map(|v| i128::from(*v))
                .collect()
        }
    };
    Ok(Samples::I(v))
}

/// `pcg32_fast` (`mcg_xsh_rs_64_32`): the output of the state before each
/// step.
fn pcg_next(state: &mut u64) -> u32 {
    let old = *state;
    *state = old.wrapping_mul(PCG_MULTIPLIER);
    (((old >> 22) ^ old) >> (22 + (old >> 61))) as u32
}

/// ClickHouse's `ReservoirSampler` (`RETURN_NAN_OR_ZERO` on empty).
#[derive(Debug, Clone)]
struct Reservoir {
    kind: Kind,
    sample_count: u64,
    total: u64,
    samples: Samples,
    rng: u64,
}

impl Reservoir {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            sample_count: SAMPLE_COUNT,
            total: 0,
            samples: Samples::new(kind),
            // `rng.seed(123456)`: an MCG's state is the seed with its two low
            // bits set.
            rng: 123_456 | 3,
        }
    }

    fn gen_random(&mut self, limit: u64) -> u64 {
        if limit <= u64::from(u32::MAX) {
            u64::from(pcg_next(&mut self.rng)) % limit
        } else {
            let hi = u64::from(pcg_next(&mut self.rng));
            let lo = u64::from(pcg_next(&mut self.rng));
            hi.wrapping_mul(u64::from(u32::MAX) + 1).wrapping_add(lo) % limit
        }
    }

    fn insert_i(&mut self, v: i128) {
        self.total = self.total.saturating_add(1);
        let Samples::I(s) = &mut self.samples else {
            return;
        };
        if (s.len() as u64) < self.sample_count {
            s.push(v);
        } else {
            let rnd = self.gen_random(self.total);
            if rnd < self.sample_count
                && let Samples::I(s) = &mut self.samples
            {
                s[rnd as usize] = v;
            }
        }
    }

    fn insert_f(&mut self, v: f64) {
        if v.is_nan() {
            return;
        }
        self.total = self.total.saturating_add(1);
        let Samples::F(s) = &mut self.samples else {
            return;
        };
        if (s.len() as u64) < self.sample_count {
            s.push(v);
        } else {
            let rnd = self.gen_random(self.total);
            if rnd < self.sample_count
                && let Samples::F(s) = &mut self.samples
            {
                s[rnd as usize] = v;
            }
        }
    }

    fn insert_all(&mut self, values: &Samples) {
        match values {
            Samples::I(v) => v.iter().for_each(|x| self.insert_i(*x)),
            Samples::F(v) => v.iter().for_each(|x| self.insert_f(*x)),
        }
    }

    fn set_sample(&mut self, idx: usize, from: &Samples) {
        match (&mut self.samples, from) {
            (Samples::I(a), Samples::I(b)) if idx < a.len() && idx < b.len() => a[idx] = b[idx],
            (Samples::F(a), Samples::F(b)) if idx < a.len() && idx < b.len() => a[idx] = b[idx],
            _ => {}
        }
    }

    /// `merge`.
    fn merge(&mut self, b: &Self) {
        if b.total <= self.sample_count {
            self.insert_all(&b.samples);
        } else if self.total <= self.sample_count {
            let from = std::mem::replace(&mut self.samples, b.samples.clone());
            self.total = b.total;
            self.insert_all(&from);
        } else {
            self.total = self.total.saturating_add(b.total);
            let frequency = self.total as f64 / b.total as f64;
            if frequency * 2.0 >= self.sample_count as f64 {
                let rnd = self.gen_random(frequency as u64);
                if rnd < self.sample_count {
                    self.set_sample(rnd as usize, &b.samples);
                }
            } else {
                let mut i = 0.0;
                while i < self.sample_count as f64 {
                    self.set_sample(i as usize, &b.samples);
                    i += frequency;
                }
            }
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.sample_count.to_le_bytes());
        out.extend_from_slice(&self.total.to_le_bytes());
        let rng = format!("{PCG_MULTIPLIER} 0 {}", self.rng);
        put_string(out, rng.as_bytes());
        let n = self.sample_count.min(self.total) as usize;
        self.samples
            .write(self.kind, out, n.min(self.samples.len()));
    }

    fn read(kind: Kind, r: &mut Reader<'_>) -> Result<Self, ChError> {
        let sample_count = r.u64()?;
        let total = r.u64()?;
        let text = super::state::codec::string(r.string()?)?;
        let rng = text
            .split_whitespace()
            .nth(2)
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| {
                super::state::codec::incorrect(format!("A reservoir's generator state {text:?}"))
            })?;
        let n = sample_count.min(total);
        if n > (1 << 30) {
            return Err(ChError {
                code: 128,
                name: "TOO_LARGE_ARRAY_SIZE",
                message: "Too large array size (maximum: 1073741824)".into(),
            });
        }
        let samples = Samples::read(kind, r, n as usize)?;
        Ok(Self {
            kind,
            sample_count,
            total,
            samples,
            rng,
        })
    }
}

/// DDSketch with logarithmic mapping and dense stores (`DDSketch.h`).
#[derive(Debug, Clone)]
struct Dd {
    relative_accuracy: f64,
    multiplier: f64,
    min_possible: f64,
    max_possible: f64,
    positive: BTreeMap<i32, f64>,
    negative: BTreeMap<i32, f64>,
    zero_count: f64,
}

/// The dense store's key range limit (`max_key_range`).
const DD_MAX_KEY_RANGE: i64 = 65_536;

impl Dd {
    fn new(relative_accuracy: f64) -> Self {
        let gamma = (1.0 + relative_accuracy) / (1.0 - relative_accuracy);
        Self {
            relative_accuracy,
            multiplier: 1.0 / gamma.ln(),
            min_possible: f64::MIN_POSITIVE * gamma,
            max_possible: f64::MAX / gamma,
            positive: BTreeMap::new(),
            negative: BTreeMap::new(),
            zero_count: 0.0,
        }
    }

    fn key(&self, value: f64) -> Result<i32, ChError> {
        if value < self.min_possible || value > self.max_possible {
            return Err(ChError::bad_arguments(format!(
                "Value {value} is out of range [{}, {}]",
                self.min_possible, self.max_possible
            )));
        }
        Ok((value.ln() * self.multiplier) as i32)
    }

    fn value(&self, key: i32) -> f64 {
        (f64::from(key) / self.multiplier).exp() * (1.0 + self.relative_accuracy)
    }

    fn add_to(store: &mut BTreeMap<i32, f64>, key: i32, weight: f64) -> Result<(), ChError> {
        *store.entry(key).or_insert(0.0) += weight;
        if let (Some((lo, _)), Some((hi, _))) = (store.first_key_value(), store.last_key_value())
            && i64::from(*hi) - i64::from(*lo) + 1 > DD_MAX_KEY_RANGE
        {
            return Err(super::state::codec::incorrect(format!(
                "DDSketch store key range too large: {}",
                i64::from(*hi) - i64::from(*lo) + 1
            )));
        }
        Ok(())
    }

    fn add(&mut self, val: f64) -> Result<(), ChError> {
        if val.is_nan() {
            return Ok(());
        }
        if val > self.min_possible {
            let k = self.key(val)?;
            Self::add_to(&mut self.positive, k, 1.0)
        } else if val < -self.min_possible {
            let k = self.key(-val)?;
            Self::add_to(&mut self.negative, k, 1.0)
        } else {
            self.zero_count += 1.0;
            Ok(())
        }
    }

    fn count(store: &BTreeMap<i32, f64>) -> f64 {
        store.values().sum()
    }

    fn key_at_rank(store: &BTreeMap<i32, f64>, rank: f64, lower: bool) -> i32 {
        let mut running = 0.0;
        for (k, c) in store {
            running += c;
            if (lower && running > rank) || (!lower && running >= rank + 1.0) {
                return *k;
            }
        }
        store.last_key_value().map_or(i32::MIN, |(k, _)| *k)
    }

    fn get(&self, q: f64) -> f64 {
        let neg = Self::count(&self.negative);
        let count = neg + self.zero_count + Self::count(&self.positive);
        if !(0.0..=1.0).contains(&q) || count == 0.0 {
            return f64::NAN;
        }
        let rank = q * (count - 1.0);
        if rank < neg {
            let reversed = neg - rank - 1.0;
            let key = Self::key_at_rank(&self.negative, reversed, false);
            -self.value(key)
        } else if rank < self.zero_count + neg {
            0.0
        } else {
            let key = Self::key_at_rank(&self.positive, rank - self.zero_count - neg, true);
            self.value(key)
        }
    }

    fn merge(&mut self, other: &Self) -> Result<(), ChError> {
        for (k, c) in &other.positive {
            Self::add_to(&mut self.positive, *k, *c)?;
        }
        for (k, c) in &other.negative {
            Self::add_to(&mut self.negative, *k, *c)?;
        }
        self.zero_count += other.zero_count;
        Ok(())
    }

    /// The engine's own partial state (not ClickHouse's: `quantileDD`'s
    /// state is `48`).
    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.zero_count.to_le_bytes());
        for store in [&self.positive, &self.negative] {
            out.extend_from_slice(&(store.len() as u64).to_le_bytes());
            for (k, c) in store {
                out.extend_from_slice(&k.to_le_bytes());
                out.extend_from_slice(&c.to_le_bytes());
            }
        }
    }

    fn read(&self, r: &mut Reader<'_>) -> Result<Self, ChError> {
        let mut d = Self::new(self.relative_accuracy);
        d.zero_count = r.f64()?;
        for i in 0..2 {
            let n = r.u64()?;
            for _ in 0..n {
                let k = r.i32()?;
                let c = r.f64()?;
                let store = if i == 0 {
                    &mut d.positive
                } else {
                    &mut d.negative
                };
                store.insert(k, c);
            }
        }
        Ok(d)
    }
}

#[derive(Debug)]
enum Data {
    Reservoir(Reservoir),
    Exact(Samples),
    Dd(Dd),
}

#[derive(Debug)]
struct QuantileAcc {
    spec: Spec,
    data: Data,
}

/// `ReservoirSampler::quantileInterpolated` over sorted samples.
fn interpolated(s: &Samples, level: f64) -> f64 {
    let n = s.len();
    if n == 0 {
        return f64::NAN;
    }
    let last = (n - 1) as f64;
    let index = (level * last).min(last).max(0.0);
    let left = index as usize;
    let right = left + 1;
    if right == n {
        return s.as_f64(left);
    }
    let left_coef = right as f64 - index;
    let right_coef = index - left as f64;
    s.as_f64(left) * left_coef + s.as_f64(right) * right_coef
}

/// `ReservoirSampler::quantileInterpolatedDecimal` over sorted samples: the
/// fraction of the index as its exact binary rational, the interpolation in
/// integers, truncated toward zero.
fn interpolated_decimal(s: &Samples, level: f64) -> Result<i128, ChError> {
    let Samples::I(v) = s else {
        return Ok(0);
    };
    let n = v.len();
    if n == 0 {
        return Ok(0);
    }
    let last = (n - 1) as f64;
    let index = (level * last).min(last).max(0.0);
    let left = index as usize;
    let right = left + 1;
    if right == n {
        return Ok(v[left]);
    }
    let right_coef = index - left as f64;
    if right_coef == 0.0 {
        return Ok(v[left]);
    }
    let bits = right_coef.to_bits();
    let exponent = (bits >> 52) & 0x7ff;
    let mantissa = bits & ((1u64 << 52) - 1);
    let (numerator, shift) = if exponent == 0 {
        (mantissa, 1074u64)
    } else {
        ((1u64 << 52) | mantissa, 1075 - exponent)
    };
    // result = trunc((l·(2^s − num) + r·num) / 2^s) = l + adj(d·num / 2^s)
    // with d = r − l, rounded toward zero as a whole.
    let a = i256::from_i128(v[left]);
    let d = i256::from_i128(v[right]).wrapping_sub(a);
    let b = d
        .checked_mul(i256::from_i128(i128::from(numerator)))
        .ok_or_else(|| ChError::unsupported("Interpolating a quantile of this decimal"))?;
    let shift = shift.min(255) as u8;
    // The sign of a·2^s + b.
    let total_negative = match a.checked_mul(i256::ONE << shift) {
        Some(scaled) if shift < 255 => scaled.checked_add(b).is_some_and(|t| t < i256::ZERO),
        _ => a < i256::ZERO || (a == i256::ZERO && b < i256::ZERO),
    };
    let floor = b >> shift;
    let q = if total_negative {
        // Ceiling of b / 2^s.
        let neg = b.wrapping_neg() >> shift;
        neg.wrapping_neg()
    } else {
        floor
    };
    let r = a.wrapping_add(q);
    r.to_i128()
        .ok_or_else(|| ChError::unsupported("Interpolating a quantile of this decimal"))
}

impl QuantileAcc {
    /// The level's answer as a value of the element type.
    fn one(&self, sorted: &Samples, level: f64, empty_nan: bool) -> Result<ScalarValue, ChError> {
        let n = sorted.len();
        match (self.spec.family, self.spec.out) {
            (Family::ExactInclusive, _) => Ok(ScalarValue::Float64(Some(if n == 0 {
                f64::NAN
            } else {
                exact_inclusive(sorted, level)
            }))),
            (_, Out::Float) => Ok(ScalarValue::Float64(Some(interpolated(sorted, level)))),
            (_, Out::Truncated) => {
                let v = if n == 0 {
                    0
                } else {
                    interpolated(sorted, level) as i128
                };
                self.native(v)
            }
            (_, Out::Decimal) => self.native(interpolated_decimal(sorted, level)?),
            (_, Out::Same) => {
                if n == 0 {
                    return match self.spec.kind {
                        Kind::F32 => Ok(ScalarValue::Float32(Some(if empty_nan {
                            f32::NAN
                        } else {
                            0.0
                        }))),
                        Kind::F64 => Ok(ScalarValue::Float64(Some(if empty_nan {
                            f64::NAN
                        } else {
                            0.0
                        }))),
                        _ => self.native(0),
                    };
                }
                let i = if level < 1.0 {
                    (level * n as f64) as usize
                } else {
                    n - 1
                };
                let i = i.min(n - 1);
                match sorted {
                    Samples::F(v) if self.spec.kind == Kind::F32 => {
                        Ok(ScalarValue::Float32(Some(v[i] as f32)))
                    }
                    Samples::F(v) => Ok(ScalarValue::Float64(Some(v[i]))),
                    Samples::I(v) => self.native(v[i]),
                }
            }
        }
    }

    /// `v` in memory as a value of the argument's type.
    fn native(&self, v: i128) -> Result<ScalarValue, ChError> {
        let w = self.spec.kind.width();
        from_memory(&self.spec.arg, &v.to_le_bytes()[..w])
    }

    fn answer(&self) -> Result<ScalarValue, ChError> {
        let values: Vec<ScalarValue> = match &self.data {
            Data::Dd(d) => self
                .spec
                .levels
                .iter()
                .map(|l| {
                    let f = d.get(*l);
                    if self.spec.out == Out::Float {
                        Ok(ScalarValue::Float64(Some(f)))
                    } else {
                        self.native(if f.is_nan() { 0 } else { f as i128 })
                    }
                })
                .collect::<Result<_, _>>()?,
            Data::Reservoir(r) => {
                let sorted = r.samples.sorted();
                self.spec
                    .levels
                    .iter()
                    .map(|l| self.one(&sorted, *l, !self.spec.many))
                    .collect::<Result<_, _>>()?
            }
            Data::Exact(s) => {
                let sorted = s.sorted();
                self.spec
                    .levels
                    .iter()
                    .map(|l| self.one(&sorted, *l, !self.spec.many))
                    .collect::<Result<_, _>>()?
            }
        };
        if !self.spec.many {
            return values
                .into_iter()
                .next()
                .ok_or_else(|| ChError::logical_error("A quantile without a level"));
        }
        let item =
            item_field(&self.spec.elem).map_err(|e| ChError::logical_error(e.to_string()))?;
        let array = ScalarValue::iter_to_array(values)
            .map_err(|e| ChError::logical_error(e.to_string()))?;
        list_scalar(array, &item).map_err(|e| ChError::logical_error(e.to_string()))
    }
}

/// `QuantileExactInclusive::getFloat` over sorted values.
fn exact_inclusive(s: &Samples, level: f64) -> f64 {
    let n = s.len();
    let h = level * (n - 1) as f64 + 1.0;
    let i = h as usize;
    if i >= n {
        return s.as_f64(n - 1);
    }
    if i < 1 {
        return s.as_f64(0);
    }
    let delta = match s {
        Samples::I(v) => (v[i] - v[i - 1]) as f64,
        Samples::F(v) => v[i] - v[i - 1],
    };
    s.as_f64(i - 1) + (h - i as f64) * delta
}

impl Accumulator for QuantileAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(a) = values.first() else {
            return Ok(());
        };
        if a.is_empty() {
            return Ok(());
        }
        let v = self::values(&self.spec.arg, self.spec.kind, a)?;
        match &mut self.data {
            Data::Reservoir(r) => r.insert_all(&v),
            Data::Exact(s) => match v {
                Samples::F(f) => {
                    s.append(&Samples::F(f.into_iter().filter(|x| !x.is_nan()).collect()))
                }
                other => s.append(&other),
            },
            Data::Dd(d) => match &v {
                Samples::I(i) => {
                    for x in i {
                        d.add(*x as f64).map_err(ch)?;
                    }
                }
                Samples::F(f) => {
                    for x in f {
                        d.add(*x).map_err(ch)?;
                    }
                }
            },
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.answer().map_err(ch)
    }

    fn size(&self) -> usize {
        size_of::<Self>()
            + match &self.data {
                Data::Reservoir(r) => r.samples.len() * 16,
                Data::Exact(s) => s.len() * 16,
                Data::Dd(d) => (d.positive.len() + d.negative.len()) * 16,
            }
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut out = Vec::new();
        match &self.data {
            Data::Reservoir(r) => r.write(&mut out),
            Data::Exact(s) => {
                // The engine's partial state: the count, then the values in
                // memory (`QuantileExactBase::serialize`'s form).
                super::state::codec::put_varuint(&mut out, s.len() as u64);
                s.write(self.spec.kind, &mut out, s.len());
            }
            Data::Dd(d) => d.write(&mut out),
        }
        Ok(vec![
            ScalarValue::Binary(Some(out)),
            ScalarValue::Boolean(Some(true)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let b = states[0].as_binary::<i32>();
        for i in 0..b.len() {
            if !b.is_valid(i) {
                continue;
            }
            let mut r = Reader::new(b.value(i));
            match &mut self.data {
                Data::Reservoir(res) => {
                    let other = Reservoir::read(self.spec.kind, &mut r).map_err(ch)?;
                    if res.total == 0
                        && res.rng == Reservoir::new(res.kind).rng
                        && super::state::adoptable(states, i)
                    {
                        *res = other;
                    } else {
                        res.merge(&other);
                    }
                }
                Data::Exact(s) => {
                    let n = r.varuint().map_err(ch)?;
                    let other = Samples::read(self.spec.kind, &mut r, n as usize).map_err(ch)?;
                    s.append(&other);
                }
                Data::Dd(d) => {
                    let other = d.read(&mut r).map_err(ch)?;
                    d.merge(&other).map_err(ch)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn three_numbers_serialise_as_clickhouse() {
        // `hex(quantileState(number)) FROM numbers(3)` on 26.9.2.8.
        let mut r = Reservoir::new(Kind::U64);
        for v in 0..3 {
            r.insert_i(v);
        }
        let mut out = Vec::new();
        r.write(&mut out);
        let hex: String = out.iter().map(|b| format!("{b:02X}")).collect();
        assert_eq!(
            hex,
            "002000000000000003000000000000001C3633363431333632323338343637393330303520302031\
             3233343539000000000000000001000000000000000200000000000000"
        );
    }

    #[test]
    fn decimal_interpolation_truncates_toward_zero() {
        let s = Samples::I(vec![-3, 4]);
        // index 0.5: -3 + 3.5 = 0.5 → 0.
        assert_eq!(interpolated_decimal(&s, 0.5).unwrap(), 0);
        let s = Samples::I(vec![-10, -3]);
        // -10 + 3.5 = -6.5 → -6.
        assert_eq!(interpolated_decimal(&s, 0.5).unwrap(), -6);
    }
}
