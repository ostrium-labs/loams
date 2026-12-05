//! The iteration orders of the two hash containers whose order ClickHouse
//! writes into a state (plan HE1 Task 29, D1800, R29.10):
//!
//! * the `-Map` combinator keeps its keys in a libc++ `std::unordered_map`
//!   (`AggregateFunctionMap.cpp`), hashed by libc++'s
//!   `std::hash<std::string_view>` or, for integer keys, the key itself;
//! * `groupUniqArray` of a `String` keeps its values in ClickHouse's
//!   `HashSetWithSavedHash<std::string_view, StringViewHash,
//!   HashTableGrower<3>>` (`AggregateFunctionGroupUniqArray.cpp`).
//!
//! Both containers' layout depends only on the sequence of distinct keys
//! inserted (inserting a key already there changes nothing), so each order
//! here is computed from that sequence. Ported from libc++'s
//! `__hash_table` and `__functional/hash.h` (LLVM, Apache-2.0 with LLVM
//! exceptions, as vendored by ClickHouse 26.9 in `contrib/llvm-project`, built
//! with `_LIBCPP_ABI_UNSTABLE`) and ClickHouse's `HashTable.h` and
//! `base/base/StringViewHash.h` (Apache-2.0). See `NOTICE`.

use crate::agg::uniq::crc32c_u64;
use crate::func::hash::city::hash128_to_64;

const K0: u64 = 0xc3a5_c85c_97cb_3127;
const K1: u64 = 0xb492_b66f_be98_f273;
const K2: u64 = 0x9ae1_6a3b_2f90_404f;
const K3: u64 = 0xc949_d7c7_509e_6557;

fn load64(s: &[u8], i: usize) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&s[i..i + 8]);
    u64::from_le_bytes(b)
}

fn load32(s: &[u8], i: usize) -> u64 {
    let mut b = [0u8; 4];
    b.copy_from_slice(&s[i..i + 4]);
    u64::from(u32::from_le_bytes(b))
}

fn rotate(v: u64, shift: u32) -> u64 {
    if shift == 0 { v } else { v.rotate_right(shift) }
}

fn shift_mix(v: u64) -> u64 {
    v ^ (v >> 47)
}

fn weak32(w: u64, x: u64, y: u64, z: u64, mut a: u64, mut b: u64) -> (u64, u64) {
    a = a.wrapping_add(w);
    b = rotate(b.wrapping_add(a).wrapping_add(z), 21);
    let c = a;
    a = a.wrapping_add(x).wrapping_add(y);
    b = b.wrapping_add(rotate(a, 44));
    (a.wrapping_add(z), b.wrapping_add(c))
}

fn weak32_at(s: &[u8], i: usize, a: u64, b: u64) -> (u64, u64) {
    weak32(
        load64(s, i),
        load64(s, i + 8),
        load64(s, i + 16),
        load64(s, i + 24),
        a,
        b,
    )
}

/// The hash of a key of up to 8 bytes shared by libc++'s CityHash (with
/// `_LIBCPP_ABI_FIX_CITYHASH_IMPLEMENTATION`) and ClickHouse's
/// `hashLessThan8`.
fn less_than8(s: &[u8]) -> u64 {
    let n = s.len();
    if n >= 4 {
        let a = load32(s, 0);
        return hash128_to_64((n as u64).wrapping_add(a << 3), load32(s, n - 4));
    }
    if n > 0 {
        let a = u32::from(s[0]);
        let b = u32::from(s[n >> 1]);
        let c = u32::from(s[n - 1]);
        let y = u64::from(a.wrapping_add(b << 8));
        let z = u64::from((n as u32).wrapping_add(c << 2));
        return shift_mix(y.wrapping_mul(K2) ^ z.wrapping_mul(K3)).wrapping_mul(K2);
    }
    K2
}

/// libc++'s `std::hash<std::string_view>` on a 64-bit target: its
/// `__murmur2_or_cityhash<size_t, 64>`, CityHash64 as libc++ keeps it (it
/// differs from CityHash v1.0.2 above 32 bytes).
pub fn libcxx_string_hash(s: &[u8]) -> u64 {
    let n = s.len();
    let len = n as u64;
    if n <= 16 {
        if n > 8 {
            let a = load64(s, 0);
            let b = load64(s, n - 8);
            return hash128_to_64(a, b.wrapping_add(len).rotate_right(n as u32)) ^ b;
        }
        return less_than8(s);
    }
    if n <= 32 {
        let a = load64(s, 0).wrapping_mul(K1);
        let b = load64(s, 8);
        let c = load64(s, n - 8).wrapping_mul(K2);
        let d = load64(s, n - 16).wrapping_mul(K0);
        return hash128_to_64(
            rotate(a.wrapping_sub(b), 43)
                .wrapping_add(rotate(c, 30))
                .wrapping_add(d),
            a.wrapping_add(rotate(b ^ K3, 20))
                .wrapping_sub(c)
                .wrapping_add(len),
        );
    }
    if n <= 64 {
        let mut z = load64(s, 24);
        let mut a = load64(s, 0).wrapping_add(len.wrapping_add(load64(s, n - 16)).wrapping_mul(K0));
        let mut b = rotate(a.wrapping_add(z), 52);
        let mut c = rotate(a, 37);
        a = a.wrapping_add(load64(s, 8));
        c = c.wrapping_add(rotate(a, 7));
        a = a.wrapping_add(load64(s, 16));
        let vf = a.wrapping_add(z);
        let vs = b.wrapping_add(rotate(a, 31)).wrapping_add(c);
        a = load64(s, 16).wrapping_add(load64(s, n - 32));
        z = z.wrapping_add(load64(s, n - 8));
        b = rotate(a.wrapping_add(z), 52);
        c = rotate(a, 37);
        a = a.wrapping_add(load64(s, n - 24));
        c = c.wrapping_add(rotate(a, 7));
        a = a.wrapping_add(load64(s, n - 16));
        let wf = a.wrapping_add(z);
        let ws = b.wrapping_add(rotate(a, 31)).wrapping_add(c);
        let r = shift_mix(
            vf.wrapping_add(ws)
                .wrapping_mul(K2)
                .wrapping_add(wf.wrapping_add(vs).wrapping_mul(K0)),
        );
        return shift_mix(r.wrapping_mul(K0).wrapping_add(vs)).wrapping_mul(K2);
    }
    let mut x = load64(s, n - 40);
    let mut y = load64(s, n - 16).wrapping_add(load64(s, n - 56));
    let mut z = hash128_to_64(load64(s, n - 48).wrapping_add(len), load64(s, n - 24));
    let mut v = weak32_at(s, n - 64, len, z);
    let mut w = weak32_at(s, n - 32, y.wrapping_add(K1), x);
    x = x.wrapping_mul(K1).wrapping_add(load64(s, 0));
    let mut left = (n - 1) & !63;
    let mut o = 0;
    loop {
        x = rotate(
            x.wrapping_add(y)
                .wrapping_add(v.0)
                .wrapping_add(load64(s, o + 8)),
            37,
        )
        .wrapping_mul(K1);
        y = rotate(y.wrapping_add(v.1).wrapping_add(load64(s, o + 48)), 42).wrapping_mul(K1);
        x ^= w.1;
        y = y.wrapping_add(v.0).wrapping_add(load64(s, o + 40));
        z = rotate(z.wrapping_add(w.0), 33).wrapping_mul(K1);
        v = weak32_at(s, o, v.1.wrapping_mul(K1), x.wrapping_add(w.0));
        w = weak32_at(
            s,
            o + 32,
            z.wrapping_add(w.1),
            y.wrapping_add(load64(s, o + 16)),
        );
        std::mem::swap(&mut z, &mut x);
        o += 64;
        left -= 64;
        if left == 0 {
            break;
        }
    }
    hash128_to_64(
        hash128_to_64(v.0, w.0)
            .wrapping_add(shift_mix(y).wrapping_mul(K1))
            .wrapping_add(z),
        hash128_to_64(v.1, w.1).wrapping_add(x),
    )
}

const NIL: usize = usize::MAX;

fn is_hash_power2(bc: usize) -> bool {
    bc > 2 && bc & (bc - 1) == 0
}

fn constrain_hash(h: u64, bc: usize) -> usize {
    let n = bc as u64;
    if bc & (bc - 1) == 0 {
        (h & (n - 1)) as usize
    } else if h < n {
        h as usize
    } else {
        (h % n) as usize
    }
}

fn next_hash_pow2(n: usize) -> usize {
    if n < 2 {
        n
    } else {
        1usize << (usize::BITS - (n - 1).leading_zeros())
    }
}

/// libc++'s `__next_prime`: the least prime at least `n` (`0` for `0`).
fn next_prime(n: usize) -> usize {
    if n == 0 {
        return 0;
    }
    let prime = |p: usize| {
        if p < 2 {
            return false;
        }
        let mut d = 2;
        while d * d <= p {
            if p.is_multiple_of(d) {
                return false;
            }
            d += 1;
        }
        true
    };
    let mut p = n;
    while !prime(p) {
        p += 1;
    }
    p
}

/// A libc++ `std::unordered_map` with unique keys and `max_load_factor` 1,
/// reduced to its node list and buckets. Node `0` is the list's
/// before-begin node (`__first_node_`); key `i` is node `i + 1`.
struct UnorderedMap {
    next: Vec<usize>,
    hash: Vec<u64>,
    buckets: Vec<usize>,
    size: usize,
}

impl UnorderedMap {
    fn rehash(&mut self, n: usize) {
        let n = if n == 1 {
            2
        } else if n & (n.wrapping_sub(1)) != 0 {
            next_prime(n)
        } else {
            n
        };
        let bc = self.buckets.len();
        if n > bc {
            self.do_rehash(n);
        } else if n < bc {
            let need = (self.size as f32).ceil() as usize;
            let n = n.max(if is_hash_power2(bc) {
                next_hash_pow2(need)
            } else {
                next_prime(need)
            });
            if n < bc {
                self.do_rehash(n);
            }
        }
    }

    fn do_rehash(&mut self, bc: usize) {
        self.buckets = vec![NIL; bc];
        if bc == 0 {
            return;
        }
        let mut pp = 0;
        let mut cp = self.next[pp];
        if cp == NIL {
            return;
        }
        let mut chash = constrain_hash(self.hash[cp], bc);
        self.buckets[chash] = pp;
        let mut phash = chash;
        pp = cp;
        cp = self.next[cp];
        while cp != NIL {
            chash = constrain_hash(self.hash[cp], bc);
            if chash == phash {
                pp = cp;
            } else if self.buckets[chash] == NIL {
                self.buckets[chash] = pp;
                pp = cp;
                phash = chash;
            } else {
                let head = self.buckets[chash];
                self.next[pp] = self.next[cp];
                self.next[cp] = self.next[head];
                self.next[head] = cp;
            }
            cp = self.next[pp];
        }
    }

    /// `__emplace_unique` of a key known not to be in the map.
    fn insert(&mut self, node: usize) {
        let h = self.hash[node];
        let bc = self.buckets.len();
        if (self.size + 1) as f32 > bc as f32 {
            let grown = 2 * bc + usize::from(!is_hash_power2(bc));
            let needed = ((self.size + 1) as f32).ceil() as usize;
            self.rehash(grown.max(needed));
        }
        let bc = self.buckets.len();
        let chash = constrain_hash(h, bc);
        let pn = self.buckets[chash];
        if pn == NIL {
            self.next[node] = self.next[0];
            self.next[0] = node;
            self.buckets[chash] = 0;
            let after = self.next[node];
            if after != NIL {
                self.buckets[constrain_hash(self.hash[after], bc)] = node;
            }
        } else {
            self.next[node] = self.next[pn];
            self.next[pn] = node;
        }
        self.size += 1;
    }
}

/// The order a libc++ `std::unordered_map` iterates its keys in, after the
/// distinct keys of hashes `hashes` were inserted in order: indices into
/// `hashes`.
pub fn unordered_map_order(hashes: &[u64]) -> Vec<usize> {
    let mut map = UnorderedMap {
        next: vec![NIL; hashes.len() + 1],
        hash: std::iter::once(0).chain(hashes.iter().copied()).collect(),
        buckets: Vec::new(),
        size: 0,
    };
    for node in 1..=hashes.len() {
        map.insert(node);
    }
    let mut order = Vec::with_capacity(hashes.len());
    let mut node = map.next[0];
    while node != NIL {
        order.push(node - 1);
        node = map.next[node];
    }
    order
}

/// ClickHouse's `StringViewHash` on x86-64 and AArch64 (`CRC32Hash`): CRC-32C
/// of the key's 8-byte words, the last word overlapping the one before,
/// copied into both halves; keys under 8 bytes as CityHash's short hash, cut
/// to 32 bits.
pub fn string_view_hash(s: &[u8]) -> u64 {
    let n = s.len();
    if n == 0 {
        return 0;
    }
    if n < 8 {
        return u64::from(less_than8(s) as u32);
    }
    let mut res = u32::MAX;
    let mut pos = 0;
    loop {
        res = crc32c_u64(res, load64(s, pos));
        pos += 8;
        if pos + 8 >= n {
            break;
        }
    }
    res = crc32c_u64(res, load64(s, n - 8));
    (u64::from(res) << 32) | u64::from(res)
}

/// The order ClickHouse's `HashSetWithSavedHash<std::string_view,
/// StringViewHash, HashTableGrower<3>>` iterates its keys in, after the
/// distinct `keys` were inserted in order: the empty key (kept apart) first,
/// then the cells in buffer order. Open addressing with linear probing; the
/// buffer grows four times once it is more than half full (twice past 2^23
/// cells), moving cells as `HashTable::resize` and `reinsert` do.
pub fn string_hash_set_order(keys: &[&[u8]]) -> Vec<usize> {
    let mut degree: u32 = 3;
    let mut buf: Vec<Option<(usize, u64)>> = vec![None; 1 << degree];
    let mut size = 0usize;
    let mut zero = None;
    let find = |buf: &[Option<(usize, u64)>], key: usize, mut place: usize| {
        let mask = buf.len() - 1;
        while let Some((k, _)) = buf[place] {
            if k == key {
                break;
            }
            place = (place + 1) & mask;
        }
        place
    };
    for (i, key) in keys.iter().enumerate() {
        if key.is_empty() {
            if zero.is_none() {
                zero = Some(i);
                size += 1;
            }
            continue;
        }
        let h = string_view_hash(key);
        let mask = buf.len() - 1;
        let place = find(&buf, i, (h as usize) & mask);
        if buf[place].is_some() {
            continue;
        }
        buf[place] = Some((i, h));
        size += 1;
        if size > 1 << (degree - 1) {
            let old = buf.len();
            degree += if degree >= 23 { 1 } else { 2 };
            buf.resize(1 << degree, None);
            let mask = buf.len() - 1;
            let reinsert = |buf: &mut Vec<Option<(usize, u64)>>, at: usize| {
                let Some((k, h)) = buf[at] else {
                    return;
                };
                let home = (h as usize) & mask;
                if home == at {
                    return;
                }
                let place = find(buf, k, home);
                if buf[place].is_some() {
                    return;
                }
                buf[place] = buf[at].take();
            };
            let mut at = 0;
            while at < old {
                reinsert(&mut buf, at);
                at += 1;
            }
            while at < buf.len() && buf[at].is_some() {
                reinsert(&mut buf, at);
                at += 1;
            }
        }
    }
    zero.into_iter()
        .chain(buf.iter().flatten().map(|(k, _)| *k))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `hex(sumMapState(map('a', 1, 'b', 0)))` on 26.9.2.8 writes `b` first.
    #[test]
    fn two_keys_iterate_as_libcxx() {
        let hashes = [libcxx_string_hash(b"a"), libcxx_string_hash(b"b")];
        assert_eq!(unordered_map_order(&hashes), vec![1, 0]);
    }

    /// Integer keys hash to themselves: 7 goes in front of 1 in their
    /// bucket of two, and once the map has grown to five buckets 6 goes in
    /// front of 1 in its bucket. `hex(sumMapState(map(1, 1, 7, 1, 6, 1)))`
    /// over `UInt64` keys writes 7, 6, 1 on 26.9.2.8.
    #[test]
    fn integer_keys_follow_the_bucket_lists() {
        assert_eq!(unordered_map_order(&[1, 7, 6]), vec![1, 2, 0]);
    }

    /// `hex(groupUniqArrayArrayState(['a', '', 'b']))` on 26.9.2.8:
    /// `030001610162`, the empty string first.
    #[test]
    fn the_empty_string_comes_first() {
        let keys: [&[u8]; 3] = [b"a", b"", b"b"];
        assert_eq!(string_hash_set_order(&keys), vec![1, 0, 2]);
    }

    #[test]
    fn long_keys_hash_as_libcxx_does() {
        // Above 32 bytes libc++'s CityHash adds the last word to `z` where
        // CityHash v1.0.2 assigns it.
        let s = [b'x'; 40];
        assert_ne!(
            libcxx_string_hash(&s),
            crate::func::hash::city::city_hash64(&s)
        );
        let short = b"abcdefghijklmnop";
        assert_eq!(
            libcxx_string_hash(short),
            crate::func::hash::city::city_hash64(short)
        );
    }
}
