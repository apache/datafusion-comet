// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Thin wrapper over the `datasketches` crate's HLL sketch, isolating all
//! crate-specific API so Comet's aggregate/scalar code depends on a stable
//! surface. Every sketch uses `HllType::Hll8` and DataSketches'
//! `DEFAULT_UPDATE_SEED` (9001), matching Spark's `HllSketchAgg`.
//!
//! Input hashing goes through the crate's `hash::value` wrappers
//! (`raw_bytes` for strings/binary without Rust's length prefix, `sign_extend`
//! for narrow integers) so the MurmurHash3-x64-128 input bytes are identical to
//! DataSketches-Java. This makes the sketches mutually readable with Spark.
//!
//! Note: the crate serializes List/Set (low-cardinality) modes in DataSketches
//! *compact* form, whereas Spark emits the *updatable* form. The bytes are
//! therefore not byte-identical to Spark's output for small inputs, but
//! DataSketches `deserialize` reads both forms, so estimates round-trip in both
//! directions. Comet must own both Partial and Final aggregation (the HLL serdes leave
//! `supportsSparkPartialToNativeFinal` and `supportsNativePartialToSparkFinal` false) so this
//! compact intermediate is only ever read back by Comet.

use datafusion::error::DataFusionError;
use datasketches::hash::value::raw_bytes;
use datasketches::hll::{HllSketch, HllType, HllUnion};

const MODE: usize = 7;
const CUR_MODE_MASK: u8 = 0x3;
const CUR_MODE_HLL: u8 = 2;
const TGT_HLL4: u8 = 0;
const TGT_HLL8: u8 = 2;
const CUR_MIN: usize = 6;
const NUM_AT_CUR_MIN: usize = 32;
const REGISTERS: usize = 40;

fn is_hll_image(bytes: &[u8]) -> bool {
    bytes[MODE] & CUR_MODE_MASK == CUR_MODE_HLL
}

fn tgt_type(bytes: &[u8]) -> u8 {
    (bytes[MODE] >> 2) & 0x3
}

/// The curMin and numAtCurMin that DataSketches-Java would write for an HLL_8 register image. The
/// crate always writes 0 and the number of zero registers, and does not keep them on deserialize.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CurMin {
    /// 0 and the number of zero registers.
    Zeros,
    /// Set by an earlier rebuild while no register was zero, possibly by the engine that wrote the
    /// input. Java's coupon updates only count registers leaving zero, so later updates leave it
    /// unchanged even if they raise the minimum.
    Fixed { cur_min: u8, num_at_cur_min: u32 },
    /// A union merged one register image into another, so Java recomputes both from the registers
    /// when the result is taken.
    Rebuild,
}

impl CurMin {
    fn from_registers(registers: &[u8]) -> Self {
        let (cur_min, num_at_cur_min) =
            registers
                .iter()
                .fold((u8::MAX, 0u32), |(min, count), &r| match r.cmp(&min) {
                    std::cmp::Ordering::Less => (r, 1),
                    std::cmp::Ordering::Equal => (min, count + 1),
                    std::cmp::Ordering::Greater => (min, count),
                });
        match cur_min {
            0 | u8::MAX => Self::Zeros,
            cur_min => Self::Fixed {
                cur_min,
                num_at_cur_min,
            },
        }
    }

    /// A union that copies an HLL_4 or HLL_6 sketch converts it to HLL_8, which counts zero
    /// registers afresh, so only an HLL_8 image carries its header over.
    fn from_image(bytes: &[u8]) -> Self {
        if !is_hll_image(bytes) || tgt_type(bytes) != TGT_HLL8 {
            return Self::Zeros;
        }
        match bytes[CUR_MIN] {
            0 => Self::Zeros,
            cur_min => Self::Fixed {
                cur_min,
                num_at_cur_min: u32::from_le_bytes(
                    bytes[NUM_AT_CUR_MIN..NUM_AT_CUR_MIN + 4]
                        .try_into()
                        .unwrap(),
                ),
            },
        }
    }

    /// Writes Java's values into an HLL_8 image the crate serialized.
    fn apply(self, bytes: &mut [u8]) {
        if !is_hll_image(bytes) {
            return;
        }
        let resolved = match self {
            Self::Rebuild => Self::from_registers(&bytes[REGISTERS..]),
            other => other,
        };
        if let Self::Fixed {
            cur_min,
            num_at_cur_min,
        } = resolved
        {
            bytes[CUR_MIN] = cur_min;
            bytes[NUM_AT_CUR_MIN..NUM_AT_CUR_MIN + 4]
                .copy_from_slice(&num_at_cur_min.to_le_bytes());
        }
    }
}

/// A DataSketches HLL_8 sketch configured to match Spark's `HllSketchAgg`.
#[derive(Debug)]
pub struct SparkHllSketch {
    inner: HllSketch,
    /// Whether the sketch was read from an image in HLL mode. Only needed for HLL_4 and HLL_6
    /// input, whose register array size can't be told apart from a coupon set's.
    hll_image: bool,
    cur_min: CurMin,
}

impl SparkHllSketch {
    /// Create an empty HLL_8 sketch with the given `lgConfigK`.
    pub fn new(lg_config_k: u8) -> Self {
        Self {
            inner: HllSketch::new(lg_config_k, HllType::Hll8).expect("lgConfigK is in [4, 21]"),
            hll_image: false,
            cur_min: CurMin::Zeros,
        }
    }

    /// Update with a 64-bit integer. Spark widens narrower integrals to `long`
    /// before hashing, so callers pass the already-widened value; Rust's `as i64`
    /// sign-extends, matching Spark's `toLong`. Rust's `Hash` for `i64` writes 8
    /// little-endian bytes with no prefix, matching DataSketches-Java `update(long)`.
    pub fn update_i64(&mut self, v: i64) {
        self.inner.update(v);
    }

    /// Update with raw bytes (used for both StringType UTF-8 bytes and
    /// BinaryType), hashing without Rust's slice length prefix. Empty inputs are
    /// skipped, matching DataSketches (and Spark), which ignore empty values.
    pub fn update_bytes(&mut self, v: &[u8]) {
        if v.is_empty() {
            return;
        }
        self.inner.update(raw_bytes::from_slice(v));
    }

    /// Serialize to DataSketches bytes (compact for List/Set modes, full for HLL
    /// array modes). Readable by Spark's `hll_sketch_estimate` / `hll_union_agg`.
    pub fn to_sketch_bytes(&self) -> Vec<u8> {
        let mut bytes = spark_layout(self.inner.serialize());
        self.cur_min.apply(&mut bytes);
        bytes
    }

    /// Deserialize a DataSketches sketch (either compact or updatable form).
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DataFusionError> {
        let inner = HllSketch::deserialize(bytes)
            .map_err(|e| DataFusionError::Execution(format!("invalid HLL sketch bytes: {e}")))?;
        // A successful deserialize has read the whole preamble.
        Ok(Self {
            inner,
            hll_image: is_hll_image(bytes),
            cur_min: CurMin::from_image(bytes),
        })
    }

    /// Whether the sketch holds the register array rather than coupons.
    fn holds_registers(&self) -> bool {
        // An HLL_8 register array takes 2^lgConfigK bytes, and a coupon set at most half that.
        self.hll_image || self.inner.estimated_size() == 1 << self.lg_config_k()
    }

    /// The configured `lgConfigK`.
    pub fn lg_config_k(&self) -> u8 {
        self.inner.lg_config_k()
    }

    /// Raw cardinality estimate (caller rounds to `i64` for Spark).
    pub fn estimate(&self) -> f64 {
        self.inner.estimate()
    }

    /// Heap bytes the sketch holds now, for accumulator `size()`. Most groups stay small, and
    /// charging every group the `2^lgConfigK`-byte register array makes grouped high-`lgConfigK`
    /// queries exhaust the memory pool.
    pub fn heap_size(&self) -> usize {
        self.inner.estimated_size()
    }
}

/// Among register images, DataSketches-Java sets the COMPACT flag only on HLL_4. An HLL_6 or HLL_8
/// register array has the same layout either way, so the flag is cleared to match Spark's. HLL_4
/// keeps it because it marks the auxiliary exceptions as stored compactly.
fn spark_layout(mut bytes: Vec<u8>) -> Vec<u8> {
    const FLAGS: usize = 5;
    const COMPACT_FLAG: u8 = 0x08;
    if is_hll_image(&bytes) && tgt_type(&bytes) != TGT_HLL4 {
        bytes[FLAGS] &= !COMPACT_FLAG;
    }
    bytes
}

/// A DataSketches HLL union configured to match Spark's `HllUnionAgg`.
#[derive(Debug)]
pub struct SparkHllUnion {
    inner: HllUnion,
    cur_min: CurMin,
}

impl SparkHllUnion {
    /// Create an empty union with the given `lgMaxK` (Spark fixes this at 12).
    pub fn new(lg_max_k: u8) -> Self {
        Self {
            inner: HllUnion::new(lg_max_k).expect("lgMaxK is in [4, 21]"),
            cur_min: CurMin::Zeros,
        }
    }

    /// The `lgMaxK` the union was created with.
    pub fn lg_max_k(&self) -> u8 {
        self.inner.lg_max_k()
    }

    /// Merge a sketch into the union without querying it. Querying after each dense merge would
    /// rebuild the register cache, which apache/datasketches-rust#317 defers until it is needed.
    pub fn merge(&mut self, sketch: &SparkHllSketch) {
        if !sketch.inner.is_empty() {
            // Follows `Union.unionImpl` in DataSketches-Java.
            self.cur_min = match (sketch.holds_registers(), self.holds_registers()) {
                (true, true) => CurMin::Rebuild,
                (true, false) if sketch.lg_config_k() > self.lg_max_k() => CurMin::Zeros,
                (true, false) => sketch.cur_min,
                (false, true) => self.cur_min,
                (false, false) => CurMin::Zeros,
            };
        }
        self.inner.update(&sketch.inner);
    }

    /// Merges a sketch the way Spark's `HllSketchAgg.merge` does, which takes the union's result
    /// after every row. Taking it settles a pending rebuild, which only differs from settling it
    /// later if coupons are merged in between, so only that case pays for reading the registers.
    pub fn merge_into_result(&mut self, sketch: &SparkHllSketch) {
        if self.cur_min == CurMin::Rebuild && !sketch.inner.is_empty() && !sketch.holds_registers()
        {
            let bytes = self.inner.to_sketch(HllType::Hll8).serialize();
            self.cur_min = CurMin::from_registers(&bytes[REGISTERS..]);
        }
        self.merge(sketch);
    }

    /// The gadget is always HLL_8; see `SparkHllSketch::holds_registers`.
    fn holds_registers(&self) -> bool {
        !self.inner.is_empty() && self.inner.estimated_size() == 1 << self.inner.lg_config_k()
    }

    /// The union result as an HLL_8 sketch's serialized bytes.
    pub fn to_sketch_bytes(&self) -> Vec<u8> {
        let mut bytes = spark_layout(self.inner.to_sketch(HllType::Hll8).serialize());
        self.cur_min.apply(&mut bytes);
        bytes
    }

    /// Heap bytes the union's gadget currently holds, for accumulator `size()`. See
    /// `SparkHllSketch::heap_size`.
    pub fn heap_size(&self) -> usize {
        self.inner.estimated_size()
    }
}

/// Estimate the distinct count from serialized sketch bytes, rounded to the
/// nearest `i64` (Spark's `hll_sketch_estimate` returns a `Long`).
pub fn estimate_from_bytes(bytes: &[u8]) -> Result<i64, DataFusionError> {
    let sketch = SparkHllSketch::from_bytes(bytes)?;
    Ok(sketch.estimate().round() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sketch_roundtrips_and_estimates() {
        let mut s = SparkHllSketch::new(12);
        for i in 0..1000i64 {
            s.update_i64(i);
        }
        let bytes = s.to_sketch_bytes();
        let est = estimate_from_bytes(&bytes).unwrap();
        assert!(
            (est - 1000).abs() <= 30,
            "estimate {est} not within 3% of 1000"
        );
    }

    #[test]
    fn union_merges_two_sketches() {
        let mut a = SparkHllSketch::new(12);
        for i in 0..1000i64 {
            a.update_i64(i);
        }
        let mut b = SparkHllSketch::new(12);
        for i in 500..1500i64 {
            b.update_i64(i);
        }
        let mut u = SparkHllUnion::new(12);
        u.merge(&a);
        u.merge(&b);
        let est = estimate_from_bytes(&u.to_sketch_bytes()).unwrap();
        assert!(
            (est - 1500).abs() <= 45,
            "union estimate {est} not within 3% of 1500"
        );
    }

    /// A sketch built from raw bytes (StringType/BinaryType path) round-trips and
    /// estimates. Empty inputs are skipped, so they do not affect the estimate.
    #[test]
    fn byte_input_roundtrips_and_estimates() {
        let mut s = SparkHllSketch::new(12);
        for i in 0..1000i64 {
            s.update_bytes(format!("val-{i}").as_bytes());
        }
        s.update_bytes(b""); // skipped, no effect
        let est = estimate_from_bytes(&s.to_sketch_bytes()).unwrap();
        assert!(
            (est - 1000).abs() <= 30,
            "estimate {est} not within 3% of 1000"
        );
    }

    /// Cross-engine regression guard: `testdata/hll_sketch_spark_lgk12.bin` was
    /// produced by Spark 3.5's `hll_sketch_agg(id)` over `range(0, 1000)`. Comet
    /// must read it and estimate the distinct count, proving the crate's
    /// serialization stays DataSketches-Java compatible across crate upgrades.
    /// (For this HLL_8 input the Comet-produced bytes are byte-identical to
    /// Spark's; low-cardinality List/Set sketches differ in bytes but remain
    /// mutually readable.)
    #[test]
    fn reads_spark_produced_sketch() {
        let bytes = include_bytes!("testdata/hll_sketch_spark_lgk12.bin");
        let est = estimate_from_bytes(bytes).unwrap();
        assert!(
            (est - 1000).abs() <= 30,
            "estimate {est} of Spark-produced sketch not within 3% of 1000"
        );
    }

    #[test]
    fn register_images_set_the_compact_flag_as_java_does() {
        let bytes = include_bytes!("testdata/hll_sketch_spark_lgk12.bin");
        let sketch = SparkHllSketch::from_bytes(bytes).unwrap();
        assert_eq!(sketch.to_sketch_bytes(), bytes.to_vec());

        let mut union = SparkHllUnion::new(12);
        union.merge(&sketch);
        let unioned = union.to_sketch_bytes();
        assert_eq!(
            unioned[7] & 0x3,
            2,
            "the union result holds the register array"
        );
        assert_eq!(
            unioned[5] & 0x08,
            0,
            "no COMPACT flag on an HLL_8 register image"
        );

        let hll4 = include_bytes!("testdata/hll4_compact_aux_lgk12_2000000.bin");
        assert_ne!(hll4[5] & 0x08, 0);
        let sketch = SparkHllSketch::from_bytes(hll4).unwrap();
        let written = sketch.to_sketch_bytes();
        assert_ne!(written[5] & 0x08, 0, "HLL_4 keeps the COMPACT flag");
        let read = SparkHllSketch::from_bytes(&written).unwrap();
        assert_eq!(read.estimate().to_bits(), sketch.estimate().to_bits());
    }

    /// Sketches serialized by DataSketches-Java 6.2.0 (the version Spark 4.1 ships) with
    /// `HllSketch.update(long)` over `0..n` at lgConfigK 12, covering the layouts a third party
    /// can hand to `hll_sketch_estimate` / `hll_union` / `hll_union_agg`:
    ///
    /// - `hll4_updatable_aux_lgk12_100000.bin`: HLL_4, `toUpdatableByteArray()`, one auxiliary-map
    ///   exception. The updatable form writes the whole aux table, empty slots included.
    /// - `hll4_compact_aux_lgk12_2000000.bin`: HLL_4, `toCompactByteArray()`, two exceptions.
    /// - `hll6_lgk12_100000.bin`: HLL_6, which has no compact form distinct from the updatable one.
    ///
    /// `java_union` is the estimate of `Union(12)` over the sketch and an HLL_8 sketch of `n..2n`,
    /// also from Java. Registers have to decode exactly for a union to match it, which is what a
    /// decoder that drops or misreads them (as `datasketches` 0.3.0 did) fails.
    fn assert_matches_java(bytes: &[u8], n: i64, java_estimate: f64, java_union: f64) {
        let sketch = SparkHllSketch::from_bytes(bytes).unwrap();
        assert!(
            (sketch.estimate() - java_estimate).abs() < 1e-6,
            "estimate {} != Java {java_estimate}",
            sketch.estimate()
        );
        let mut other = SparkHllSketch::new(12);
        for i in n..2 * n {
            other.update_i64(i);
        }
        let mut union = SparkHllUnion::new(12);
        union.merge(&sketch);
        union.merge(&other);
        let result = SparkHllSketch::from_bytes(&union.to_sketch_bytes()).unwrap();
        assert!(
            (result.estimate() - java_union).abs() < 1e-6,
            "union estimate {} != Java {java_union}",
            result.estimate()
        );
    }

    #[test]
    fn reads_java_updatable_hll4_with_aux_entries() {
        assert_matches_java(
            include_bytes!("testdata/hll4_updatable_aux_lgk12_100000.bin"),
            100_000,
            101148.48322141083,
            203363.1420443808,
        );
    }

    #[test]
    fn reads_java_compact_hll4_with_aux_entries() {
        assert_matches_java(
            include_bytes!("testdata/hll4_compact_aux_lgk12_2000000.bin"),
            2_000_000,
            1993970.3281685747,
            4033480.112300425,
        );
    }

    #[test]
    fn reads_java_hll6() {
        assert_matches_java(
            include_bytes!("testdata/hll6_lgk12_100000.bin"),
            100_000,
            101148.48322141083,
            203363.1420443808,
        );
    }

    /// Fixtures from DataSketches-Java 6.2.0 at lgConfigK 4. Partials over the even and the odd
    /// values of `0..1000` leave no register empty, and three registers hold the minimum, 5. The
    /// partial over `1006..1009` raises one of them.
    fn partials_raising_a_minimum_register() -> [SparkHllSketch; 3] {
        [
            (0..1000).step_by(2),
            (1..1000).step_by(2),
            (1006..1009).step_by(1),
        ]
        .map(|values| {
            let mut sketch = SparkHllSketch::new(4);
            for v in values {
                sketch.update_i64(v);
            }
            SparkHllSketch::from_bytes(&sketch.to_sketch_bytes()).unwrap()
        })
    }

    fn cur_min(bytes: &[u8]) -> (u8, u32) {
        let num_at_cur_min = &bytes[NUM_AT_CUR_MIN..NUM_AT_CUR_MIN + 4];
        (
            bytes[CUR_MIN],
            u32::from_le_bytes(num_at_cur_min.try_into().unwrap()),
        )
    }

    /// Java recomputes curMin and numAtCurMin when a union merges two register arrays, and later
    /// coupon updates leave them alone. Past the dense merge only the header is compared: Java also
    /// adds coupon updates to the HIP accumulator of an out-of-order sketch, which the crate does
    /// not, and neither reads it.
    #[test]
    fn union_results_write_javas_cur_min() {
        let dense = include_bytes!("testdata/hll8_union_dense_lgk4.bin");
        let per_row_java = include_bytes!("testdata/hll8_sketch_agg_dense_dense_list_lgk4.bin");
        let one_union_java = include_bytes!("testdata/hll8_union_dense_dense_list_lgk4.bin");
        assert_eq!(cur_min(dense), (5, 3));
        assert_eq!(cur_min(per_row_java), (5, 3));
        assert_eq!(cur_min(one_union_java), (5, 2));
        let [evens, odds, tail] = partials_raising_a_minimum_register();

        // Spark's HllSketchAgg takes the union's result after every merged partial.
        let mut per_row = SparkHllUnion::new(4);
        per_row.merge_into_result(&evens);
        per_row.merge_into_result(&odds);
        assert_eq!(per_row.to_sketch_bytes(), dense.to_vec());
        per_row.merge_into_result(&tail);
        assert_eq!(cur_min(&per_row.to_sketch_bytes()), cur_min(per_row_java));

        // HllUnionAgg keeps one union, which recomputes them only when its result is taken.
        let mut one_union = SparkHllUnion::new(4);
        for sketch in [&evens, &odds, &tail] {
            one_union.merge(sketch);
        }
        assert_eq!(
            cur_min(&one_union.to_sketch_bytes()),
            cur_min(one_union_java)
        );

        // A union that starts from a sketch read back from Java's bytes keeps its header, so Java's
        // hll_union of the dense result and the tail matches the per-row result.
        let mut copied = SparkHllUnion::new(4);
        copied.merge(&SparkHllSketch::from_bytes(dense).unwrap());
        copied.merge(&tail);
        assert_eq!(cur_min(&copied.to_sketch_bytes()), cur_min(per_row_java));
    }

    /// Ordinary HLL_4 input, Java's default target type, with no exceptions at all.
    #[test]
    fn hll4_without_aux_entries_reads() {
        use datasketches::hll::{HllSketch, HllType};
        let mut sketch = HllSketch::new(12, HllType::Hll4).unwrap();
        for i in 0..1_000i64 {
            sketch.update(i);
        }
        let read = SparkHllSketch::from_bytes(&sketch.serialize()).unwrap();
        assert!(
            (read.estimate() - sketch.estimate()).abs() < 1e-6,
            "estimate {}",
            read.estimate()
        );
    }

    /// Heap bytes an HLL_8 sketch holds, read back from its preamble. A LIST is stored inline.
    fn allocated(bytes: &[u8]) -> usize {
        const LG_K: usize = 3;
        const LG_ARR: usize = 4;
        // The low two bits of the mode byte are the current mode: 0 LIST, 1 SET, 2 HLL.
        match bytes[MODE] & CUR_MODE_MASK {
            0 => 0,
            1 => 4 << bytes[LG_ARR],
            _ => 1 << bytes[LG_K],
        }
    }

    /// `heap_size` reports what the crate holds, not the dense maximum. Walk each lgConfigK
    /// through every SET resize and the promotion, with duplicates mixed in, and compare against
    /// what the crate serializes.
    #[test]
    fn heap_size_follows_the_crates_layout() {
        for lg_k in [4u8, 7, 8, 11, 14] {
            let mut sketch = SparkHllSketch::new(lg_k);
            // Past the promotion, which comes after 7 coupons below lgConfigK 8 and at 3/4 of
            // 2^(lgConfigK - 3) coupons from there.
            for i in 0..(1i64 << (lg_k - 3)) + 64 {
                sketch.update_i64(i);
                sketch.update_i64(i / 2);
                let actual = allocated(&sketch.to_sketch_bytes());
                assert_eq!(sketch.heap_size(), actual, "lgConfigK {lg_k}, value {i}");
            }
            assert_eq!(sketch.heap_size(), 1 << lg_k, "lgConfigK {lg_k} ends dense");
        }
    }

    /// At lgConfigK 21 the register array is 2 MiB, but a small group holds a few dozen bytes and
    /// a large one only becomes dense after ~200,000 distinct values.
    #[test]
    fn high_lg_config_k_is_charged_for_what_it_holds() {
        let mut sketch = SparkHllSketch::new(21);
        let mut next = 0i64;
        for checkpoint in [1i64, 100, 10_000, 150_000, 250_000] {
            while next < checkpoint {
                sketch.update_i64(next);
                next += 1;
            }
            let actual = allocated(&sketch.to_sketch_bytes());
            assert_eq!(sketch.heap_size(), actual, "after {checkpoint} values");
            if checkpoint == 1 {
                assert_eq!(actual, 0, "one value sits in the inline LIST");
            }
        }
        assert_eq!(sketch.heap_size(), 1 << 21);
    }

    /// A union's gadget stays small while it takes small sketches. Merging a sketch that holds the
    /// register array promotes it however little that sketch has seen, so the charge has to follow
    /// the gadget's mode, not its estimate.
    #[test]
    fn union_heap_size_follows_the_crates_layout() {
        let sketch = |values: std::ops::Range<i64>| {
            let mut s = SparkHllSketch::new(16);
            for v in values {
                s.update_i64(v);
            }
            s
        };
        let mut union = SparkHllUnion::new(16);
        union.merge(&sketch(0..5));
        union.merge(&sketch(5..40));
        assert_eq!(union.heap_size(), allocated(&union.to_sketch_bytes()));
        assert_eq!(union.heap_size(), 256, "40 coupons fit a 64-slot SET");

        // An HLL-mode sketch with one register set: every estimate it or a union with it gives is
        // tiny. Preamble offsets: HIP 8, KxQ0 16, KxQ1 24, zero-register count 32.
        let mut bytes = sketch(0..20_000).to_sketch_bytes();
        assert_eq!(allocated(&bytes), 1 << 16);
        // An HLL array mode preamble is 40 bytes, where the register block starts.
        let registers = &mut bytes[40..];
        registers.fill(0);
        registers[0] = 1;
        let zeros = (1u32 << 16) - 1;
        bytes[8..16].copy_from_slice(&1.0f64.to_le_bytes());
        bytes[16..24].copy_from_slice(&(f64::from(zeros) + 0.5).to_le_bytes());
        bytes[24..32].copy_from_slice(&0.0f64.to_le_bytes());
        bytes[32..36].copy_from_slice(&zeros.to_le_bytes());
        let barely_used = SparkHllSketch::from_bytes(&bytes).unwrap();
        assert!(barely_used.estimate() < 2.0);
        assert_eq!(barely_used.heap_size(), 1 << 16);

        union.merge(&barely_used);
        assert!(union.inner.estimate() < 100.0);
        assert_eq!(allocated(&union.to_sketch_bytes()), 1 << 16);
        assert_eq!(union.heap_size(), 1 << 16);
    }
}
