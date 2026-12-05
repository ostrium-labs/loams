//! `uniq` and `uniqExact` (plan HE1 Task 29).
//!
//! `uniq` is ClickHouse's `UniquesHashSet` (`src/AggregateFunctions/
//! UniquesHashSet.h`, Apache-2.0; see `NOTICE`), ported so that its answers
//! and its state's bytes are ClickHouse's: each value is hashed as
//! `AggregateFunctionUniqTraits` and `UniqVariadicHash` hash it, the hash is
//! cut to 32 bits, and the set keeps the hashes with open addressing and
//! linear probing, thinning out the ones not divisible by `2^skip_degree`
//! once it holds more than 65 536.
//!
//! The hash per argument type (`AggregateFunctionUniq.cpp`):
//!
//! * one number of at most 64 bits, `Bool`, an enum, `Date`, `Date32`,
//!   `DateTime` or `IPv4`: the value widened to 64 bits (signed ones with
//!   their sign, floats as their bits), then `intHash64` (without
//!   `intHash64`'s SQL salt: `DefaultHash<UInt64>`);
//! * one `String` or `FixedString`: CityHash64 v1.0.2 of the bytes, then
//!   `intHash64`; one `UUID`: `intHash64` of its halves XOR-ed; one `IPv6`:
//!   CityHash64 of its 16 bytes, then `intHash64`;
//! * anything else (several arguments, a tuple, a decimal, a `DateTime64`):
//!   CityHash64 of each argument's bytes in memory, combined left to right
//!   with `Hash128to64(hash(next), so_far)`, not re-hashed.
//!
//! `uniqExact` counts the distinct argument tuples exactly (ClickHouse keeps
//! numbers as they are and a 128-bit SipHash of anything else, so both count
//! the same).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Accumulator;
use loams_house_types::{ChError, ChType};

use super::state::CodecRef;
use super::state::codec::{Reader, put_varuint, write_value};
use super::{Agg, AggRef, ch, combinators, core};
use crate::func::hash::city::{city_hash64, hash128_to_64};

/// ClickHouse's `intHash64` as `DefaultHash<UInt64>` uses it: Murmur3's
/// finaliser, no salt.
pub fn int_hash64(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^= x >> 33;
    x
}

const fn crc32c_table() -> [u32; 256] {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                (c >> 1) ^ 0x82f6_3b78
            } else {
                c >> 1
            };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
}

static CRC32C: [u32; 256] = crc32c_table();

/// SSE 4.2's `crc32` of the eight bytes of `x` from the register `crc`
/// (`_mm_crc32_u64`): CRC-32C without the inversions.
pub fn crc32c_u64(mut crc: u32, x: u64) -> u32 {
    for b in x.to_le_bytes() {
        crc = CRC32C[((crc ^ u32::from(b)) & 0xff) as usize] ^ (crc >> 8);
    }
    crc
}

/// ClickHouse's `intHashCRC32`: SSE 4.2's `crc32` of the eight bytes of `x`
/// from an all-ones register, without the final inversion.
pub fn int_hash_crc32(x: u64) -> u64 {
    u64::from(crc32c_u64(0xffff_ffff, x))
}

const MAX_SIZE_DEGREE: u32 = 17;
const MAX_SIZE: u32 = 1 << (MAX_SIZE_DEGREE - 1);
const BITS_FOR_SKIP: u32 = 32 - MAX_SIZE_DEGREE;
const INITIAL_SIZE_DEGREE: u8 = 4;
const MAX_SKIP_DEGREE: u8 = (BITS_FOR_SKIP + 1) as u8;

/// ClickHouse's `UniquesHashSet` over 32-bit hashes.
#[derive(Debug, Clone)]
pub struct UniquesHashSet {
    m_size: u32,
    size_degree: u8,
    skip_degree: u8,
    has_zero: bool,
    buf: Vec<u32>,
}

impl Default for UniquesHashSet {
    fn default() -> Self {
        Self::with_degree(INITIAL_SIZE_DEGREE)
    }
}

fn too_large() -> ChError {
    ChError::logical_error("Cannot write UniquesHashSet: too large size_degree.")
}

impl UniquesHashSet {
    fn with_degree(size_degree: u8) -> Self {
        Self {
            m_size: 0,
            size_degree,
            skip_degree: 0,
            has_zero: false,
            buf: vec![0; 1 << size_degree],
        }
    }

    fn buf_size(&self) -> usize {
        1 << self.size_degree
    }

    fn max_fill(&self) -> u32 {
        1 << (self.size_degree - 1)
    }

    fn mask(&self) -> usize {
        self.buf_size() - 1
    }

    fn place(&self, x: u32) -> usize {
        ((x >> BITS_FOR_SKIP) as usize) & self.mask()
    }

    fn good(&self, hash: u32) -> bool {
        let s = u32::from(self.skip_degree);
        s >= 32 || hash == ((hash >> s) << s)
    }

    fn rehash(&mut self) {
        for i in 0..self.buf_size() {
            let x = self.buf[i];
            if x != 0 {
                if !self.good(x) {
                    self.buf[i] = 0;
                    self.m_size -= 1;
                } else if i != self.place(x) {
                    self.buf[i] = 0;
                    self.reinsert(x);
                }
            }
        }
        // The first collision chain once more (ClickHouse's comment in
        // `resize`).
        let mut i = 0;
        while i < self.buf_size() && self.buf[i] != 0 {
            let x = self.buf[i];
            if i != self.place(x) {
                self.buf[i] = 0;
                self.reinsert(x);
            }
            i += 1;
        }
    }

    fn resize(&mut self) {
        let old_size = self.buf_size();
        self.size_degree += 1;
        self.buf.resize(self.buf_size(), 0);
        let mut i = 0;
        while i < old_size || self.buf[i] != 0 {
            let x = self.buf[i];
            if x != 0 {
                let mut p = self.place(x);
                if p != i {
                    while self.buf[p] != 0 && self.buf[p] != x {
                        p = (p + 1) & self.mask();
                    }
                    if self.buf[p] != x {
                        self.buf[p] = x;
                        self.buf[i] = 0;
                    }
                }
            }
            i += 1;
        }
    }

    fn insert_impl(&mut self, x: u32) {
        if x == 0 {
            self.m_size += u32::from(!self.has_zero);
            self.has_zero = true;
            return;
        }
        let mut p = self.place(x);
        while self.buf[p] != 0 && self.buf[p] != x {
            p = (p + 1) & self.mask();
        }
        if self.buf[p] == x {
            return;
        }
        self.buf[p] = x;
        self.m_size += 1;
    }

    fn reinsert(&mut self, x: u32) {
        let mut p = self.place(x);
        while self.buf[p] != 0 {
            p = (p + 1) & self.mask();
        }
        self.buf[p] = x;
    }

    fn shrink_if_need(&mut self) -> Result<(), ChError> {
        if self.m_size > self.max_fill() {
            if self.m_size > MAX_SIZE {
                while self.m_size > MAX_SIZE {
                    if self.skip_degree >= MAX_SKIP_DEGREE {
                        return Err(super::state::codec::incorrect(format!(
                            "Cannot thin out UniquesHashSet: {} elements remain at the maximum \
                             skip degree of {MAX_SKIP_DEGREE}",
                            self.m_size
                        )));
                    }
                    self.skip_degree += 1;
                    self.rehash();
                }
            } else {
                self.resize();
            }
        }
        Ok(())
    }

    /// Inserts a 32-bit hash (`insertHash`).
    pub fn insert_hash(&mut self, h: u32) -> Result<(), ChError> {
        if !self.good(h) {
            return Ok(());
        }
        self.insert_impl(h);
        self.shrink_if_need()
    }

    /// The estimate (`size`).
    pub fn size(&self) -> u64 {
        if self.skip_degree == 0 {
            return u64::from(self.m_size);
        }
        let skip = u32::from(self.skip_degree);
        let mut res = u64::from(self.m_size) * (1u64 << skip);
        res += int_hash_crc32(u64::from(self.m_size)) & ((1u64 << skip) - 1);
        let p32 = 1u64 << 32;
        if res >= p32 {
            res = p32 - 1;
        }
        let p = p32 as f64;
        (p * (p.ln() - ((p32 - res) as f64).ln())).round() as u64
    }

    /// Merges `rhs` in (`merge`).
    pub fn merge(&mut self, rhs: &Self) -> Result<(), ChError> {
        if rhs.skip_degree > self.skip_degree {
            self.skip_degree = rhs.skip_degree;
            self.rehash();
        }
        if !self.has_zero && rhs.has_zero {
            self.has_zero = true;
            self.m_size += 1;
            self.shrink_if_need()?;
        }
        for &x in &rhs.buf {
            if x != 0 && self.good(x) {
                self.insert_impl(x);
                self.shrink_if_need()?;
            }
        }
        Ok(())
    }

    /// Appends ClickHouse's serialisation (`write`).
    pub fn write(&self, out: &mut Vec<u8>) -> Result<(), ChError> {
        if self.m_size > MAX_SIZE {
            return Err(too_large());
        }
        out.push(self.skip_degree);
        put_varuint(out, u64::from(self.m_size));
        if self.has_zero {
            out.extend_from_slice(&0u32.to_le_bytes());
        }
        for &x in &self.buf {
            if x != 0 {
                out.extend_from_slice(&x.to_le_bytes());
            }
        }
        Ok(())
    }

    /// Reads ClickHouse's serialisation (`read`).
    pub fn read(r: &mut Reader<'_>) -> Result<Self, ChError> {
        let skip_degree = r.u8()?;
        if skip_degree > MAX_SKIP_DEGREE {
            return Err(super::state::codec::incorrect(format!(
                "Cannot read UniquesHashSet: skip degree is {skip_degree}, which exceeds the \
                 maximum value of {MAX_SKIP_DEGREE}"
            )));
        }
        let m_size = r.varuint()?;
        if m_size > u64::from(MAX_SIZE) {
            return Err(super::state::codec::incorrect(
                "Cannot read UniquesHashSet: too large size_degree.",
            ));
        }
        let m_size = m_size as u32;
        let degree = if m_size <= 1 {
            INITIAL_SIZE_DEGREE
        } else {
            INITIAL_SIZE_DEGREE.max((f64::from(m_size - 1).log2() as u8) + 2)
        };
        let mut set = Self::with_degree(degree);
        set.skip_degree = skip_degree;
        set.m_size = m_size;
        for _ in 0..m_size {
            let x = u32::from_le_bytes(r.array()?);
            if x == 0 {
                set.has_zero = true;
            } else {
                set.reinsert(x);
            }
        }
        Ok(set)
    }

    /// The length of a serialised set at the reader, without reading it
    /// (`skip`).
    pub fn skip(r: &mut Reader<'_>) -> Result<(), ChError> {
        r.u8()?;
        let n = r.varuint()?;
        if n > u64::from(MAX_SIZE) {
            return Err(super::state::codec::incorrect(
                "Cannot read UniquesHashSet: too large size_degree.",
            ));
        }
        r.bytes(4 * n as usize)?;
        Ok(())
    }
}

/// How `uniq` hashes its arguments.
#[derive(Debug, Clone)]
enum Hashing {
    /// One argument hashed by its type, then `intHash64`.
    Single(ChType),
    /// `UniqVariadicHash<false, …>` over these types' bytes in memory.
    Variadic(Vec<ChType>),
    /// One tuple whose elements are hashed as `Variadic`.
    Tuple(Vec<ChType>),
}

/// The width of `t`'s value in memory when ClickHouse's `getDataAt` is its
/// bytes (`isValueUnambiguouslyRepresentedInContiguousMemoryRegion`), or
/// `Some(None)` for the strings, `None` when it is not contiguous.
fn contiguous(t: &ChType) -> Option<Option<usize>> {
    match t {
        ChType::String => Some(None),
        other => super::state::codec::fixed_width(other).map(Some),
    }
}

fn single_ok(t: &ChType) -> bool {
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
            | ChType::Date32
            | ChType::DateTime(_)
            | ChType::IPv4
            | ChType::String
            | ChType::FixedString(_)
            | ChType::Uuid
            | ChType::IPv6
    )
}

impl Hashing {
    fn of(args: &[ChType]) -> Result<Self, ChError> {
        let unsupported = |t: &ChType| {
            ChError::unsupported(format!("uniq of {t} (only contiguous values are hashed)"))
        };
        match args {
            [] => Err(ChError::number_of_arguments_doesnt_match(
                "Incorrect number of arguments for aggregate function uniq",
            )),
            [ChType::Tuple(elements)] => {
                let types: Vec<ChType> = elements.iter().map(|(_, t)| t.clone()).collect();
                if let Some(t) = types.iter().find(|t| contiguous(t).is_none()) {
                    return Err(unsupported(t));
                }
                Ok(Self::Tuple(types))
            }
            [t] if single_ok(t) => Ok(Self::Single(t.clone())),
            _ => {
                if let Some(t) = args.iter().find(|t| contiguous(t).is_none()) {
                    return Err(unsupported(t));
                }
                Ok(Self::Variadic(args.to_vec()))
            }
        }
    }

    /// The 32-bit hashes of `rows` rows of `values`.
    fn hashes(&self, values: &[ArrayRef]) -> Result<Vec<u32>, ChError> {
        let rows = values.first().map_or(0, |a| a.len());
        match self {
            Self::Single(t) => {
                let keys = single_keys(t, &values[0])?;
                Ok(keys.into_iter().map(|k| int_hash64(k) as u32).collect())
            }
            Self::Variadic(types) => variadic(types, values, rows),
            Self::Tuple(types) => {
                let st = values[0].as_struct();
                variadic(types, st.columns(), rows)
            }
        }
    }
}

fn scalar(a: &ArrayRef, row: usize) -> Result<ScalarValue, ChError> {
    ScalarValue::try_from_array(a, row).map_err(|e| ChError::logical_error(e.to_string()))
}

/// `AggregateFunctionUniqTraits::hash` of each row of `a` (of `t`) as the
/// `UInt64` key `UniquesHashSet` hashes again.
fn single_keys(t: &ChType, a: &ArrayRef) -> Result<Vec<u64>, ChError> {
    let n = a.len();
    let mut out = Vec::with_capacity(n);
    match t {
        ChType::String => match a.data_type() {
            DataType::Utf8 => {
                let s = a.as_string::<i32>();
                out.extend((0..n).map(|i| city_hash64(s.value(i).as_bytes())));
            }
            DataType::LargeUtf8 => {
                let s = a.as_string::<i64>();
                out.extend((0..n).map(|i| city_hash64(s.value(i).as_bytes())));
            }
            DataType::Utf8View => {
                let s = a.as_string_view();
                out.extend((0..n).map(|i| city_hash64(s.value(i).as_bytes())));
            }
            DataType::Binary => {
                let s = a.as_binary::<i32>();
                out.extend((0..n).map(|i| city_hash64(s.value(i))));
            }
            other => {
                return Err(ChError::logical_error(format!(
                    "A String laid out as {other}"
                )));
            }
        },
        ChType::FixedString(_) | ChType::IPv6 => {
            let s = a.as_fixed_size_binary();
            out.extend((0..n).map(|i| city_hash64(s.value(i))));
        }
        ChType::Uuid => {
            let s = a.as_fixed_size_binary();
            for i in 0..n {
                let b = s.value(i);
                let hi = u64::from_be_bytes(b[..8].try_into().unwrap_or([0; 8]));
                let lo = u64::from_be_bytes(b[8..].try_into().unwrap_or([0; 8]));
                // `DefaultHash64<UUID>`: `intHash64` of the halves XOR-ed;
                // the outer `intHash64` comes after, as for every key.
                out.push(int_hash64(hi ^ lo));
            }
        }
        ChType::Float32 => {
            for i in 0..n {
                match scalar(a, i)? {
                    ScalarValue::Float32(Some(f)) => out.push(u64::from(f.to_bits())),
                    v => return Err(ChError::logical_error(format!("Float32 value {v:?}"))),
                }
            }
        }
        ChType::Float64 => {
            for i in 0..n {
                match scalar(a, i)? {
                    ScalarValue::Float64(Some(f)) => out.push(f.to_bits()),
                    v => return Err(ChError::logical_error(format!("Float64 value {v:?}"))),
                }
            }
        }
        _ => {
            for i in 0..n {
                let v = scalar(a, i)?;
                let x = super::state::codec::native_int(t, &v)?.unwrap_or(0);
                // Sign-extended to 64 bits for signed types, as
                // `static_cast<UInt64>` widens them.
                out.push(x as i64 as u64);
            }
        }
    }
    Ok(out)
}

/// `UniqVariadicHash<false, …>`: CityHash64 of each argument's bytes in
/// memory, combined left to right, cut to 32 bits (`TrivialHash`).
fn variadic(types: &[ChType], values: &[ArrayRef], rows: usize) -> Result<Vec<u32>, ChError> {
    let mut out = Vec::with_capacity(rows);
    let mut bytes = Vec::new();
    for row in 0..rows {
        let mut hash = 0u64;
        for (i, (t, a)) in types.iter().zip(values).enumerate() {
            bytes.clear();
            let v = scalar(a, row)?;
            if *t == ChType::String {
                let mut prefixed = Vec::new();
                write_value(t, &v, &mut prefixed)?;
                let mut r = Reader::new(&prefixed);
                bytes.extend_from_slice(r.string()?);
            } else {
                write_value(t, &v, &mut bytes)?;
            }
            let h = city_hash64(&bytes);
            hash = if i == 0 { h } else { hash128_to_64(h, hash) };
        }
        out.push(hash as u32);
    }
    Ok(out)
}

/// `uniq`.
pub fn uniq(args: &[ChType]) -> Result<AggRef, ChError> {
    Ok(Arc::new(Uniq {
        hashing: Hashing::of(args)?,
        result: ChType::UInt64,
    }))
}

/// `uniqExact` (and `countDistinct`'s implementation): `count` of the
/// distinct argument tuples.
pub fn uniq_exact(args: &[ChType]) -> Result<AggRef, ChError> {
    if args.is_empty() {
        return Err(ChError::number_of_arguments_doesnt_match(
            "Incorrect number of arguments for aggregate function uniqExact",
        ));
    }
    Ok(combinators::distinct(
        Arc::new(core::Count::new(args)),
        args,
    ))
}

#[derive(Debug)]
struct Uniq {
    hashing: Hashing,
    result: ChType,
}

impl Agg for Uniq {
    fn result(&self) -> &ChType {
        &self.result
    }

    fn state(&self) -> Vec<DataType> {
        super::state::sketch_state()
    }

    fn accumulator(&self) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(UniqAcc {
            hashing: self.hashing.clone(),
            set: UniquesHashSet::default(),
            pristine: true,
        }))
    }

    fn default_when_only_null(&self) -> bool {
        true
    }

    fn codec(&self) -> Option<CodecRef> {
        Some(Arc::new(super::state::uniq::UniqCodec))
    }
}

#[derive(Debug)]
struct UniqAcc {
    hashing: Hashing,
    set: UniquesHashSet,
    /// Nothing added or merged yet (R29.4: one engine partial state merged
    /// into a pristine accumulator is adopted as it is).
    pristine: bool,
}

impl Accumulator for UniqAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.first().is_none_or(|a| a.is_empty()) {
            return Ok(());
        }
        self.pristine = false;
        for h in self.hashing.hashes(values).map_err(ch)? {
            self.set.insert_hash(h).map_err(ch)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::UInt64(Some(self.set.size())))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.set.buf.len() * 4
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut out = Vec::new();
        self.set.write(&mut out).map_err(ch)?;
        Ok(vec![
            ScalarValue::Binary(Some(out)),
            ScalarValue::Boolean(Some(true)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let b = states[0].as_binary::<i32>();
        for i in 0..b.len() {
            if b.is_valid(i) {
                let rhs = UniquesHashSet::read(&mut Reader::new(b.value(i))).map_err(ch)?;
                if self.pristine && super::state::adoptable(states, i) {
                    self.set = rhs;
                } else {
                    self.set.merge(&rhs).map_err(ch)?;
                }
                self.pristine = false;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_table_is_castagnoli() {
        // RFC 3720's check: CRC-32C of 32 zero bytes is 0x8A9136AA.
        let mut crc = 0xffff_ffffu32;
        for _ in 0..32 {
            crc = CRC32C[(crc & 0xff) as usize] ^ (crc >> 8);
        }
        assert_eq!(!crc, 0x8a91_36aa);
    }

    #[test]
    fn three_numbers_serialise_as_clickhouse() {
        // `hex(uniqState(number)) FROM numbers(3)` on 26.9.2.8.
        let mut set = UniquesHashSet::default();
        for v in 0..3u64 {
            set.insert_hash(int_hash64(v) as u32).unwrap();
        }
        let mut out = Vec::new();
        set.write(&mut out).unwrap();
        let hex: String = out.iter().map(|b| format!("{b:02X}")).collect();
        assert_eq!(hex, "0003000000002CCBC234E7830665");
        assert_eq!(set.size(), 3);
    }
}
