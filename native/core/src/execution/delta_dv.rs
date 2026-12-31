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

//! Delta Lake deletion-vector decoding and translation into DataFusion
//! [`ParquetAccessPlan`]s (feature = "delta").
//!
//! Wire formats implemented here (from delta-spark's `DeletionVectorStore` /
//! `RoaringBitmapArray`, v3.3.2):
//! - On-disk DV file: 1 version byte at the start of the file; at
//!   `descriptor.offset`: `[i32 BE size][data: size bytes][i32 BE CRC32(data)]`.
//! - `data`: `[i32 LE magic]` then either
//!   - magic 1681511376 ("native"): `[i32 LE count]`, then per bitmap
//!     `[i32 LE size][standard 32-bit RoaringBitmap]`, keys implicit (index);
//!   - magic 1681511377 ("portable", the spec's 64-bit extension): `[i64 LE
//!     count]`, then per bitmap `[i32 LE key][standard 32-bit RoaringBitmap]`
//!     with keys ascending -- exactly [`RoaringTreemap`]'s serialized form.

use std::mem::size_of;
use std::sync::Arc;

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_datasource::FileRange;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use roaring::{RoaringBitmap, RoaringTreemap};

use crate::execution::operators::ExecutionError;
use crate::execution::operators::ExecutionError::GeneralError;
use crate::parquet::metadata_cache::store_metadata_cache;
use datafusion_comet_proto::spark_operator::DeltaSparkDvDescriptor;

const NATIVE_MAGIC: i32 = 1681511376;
const PORTABLE_MAGIC: i32 = 1681511377;

/// Unframe a DV blob read from `descriptor.offset` of a DV file:
/// `[i32 BE size][data][i32 BE crc]`. Verifies both the size against the
/// descriptor's `size_in_bytes` and the CRC32 checksum.
/// An inline payload carries no framing, so its length is checked against the descriptor here,
/// the way `unframe_dv_blob` checks an on-disk blob's size header.
fn check_inline_payload_size(
    file_path: &str,
    payload: &[u8],
    size_in_bytes: i32,
) -> Result<(), ExecutionError> {
    if payload.len() as i64 != i64::from(size_in_bytes) {
        return Err(GeneralError(format!(
            "Inline deletion vector for {file_path} has {} bytes but its descriptor says {size_in_bytes}",
            payload.len()
        )));
    }
    Ok(())
}

pub fn unframe_dv_blob(blob: &[u8], expected_size: usize) -> Result<&[u8], ExecutionError> {
    if blob.len() < 8 {
        return Err(GeneralError(format!(
            "Deletion vector blob too short: {} bytes",
            blob.len()
        )));
    }
    let size = i32::from_be_bytes(blob[0..4].try_into().unwrap());
    if size < 0 || size as usize != expected_size {
        return Err(GeneralError(format!(
            "Deletion vector size mismatch: file says {size}, descriptor says {expected_size}"
        )));
    }
    let end = 4 + size as usize;
    if blob.len() < end + 4 {
        return Err(GeneralError(format!(
            "Deletion vector blob truncated: need {} bytes, have {}",
            end + 4,
            blob.len()
        )));
    }
    let data = &blob[4..end];
    let expected_crc = i32::from_be_bytes(blob[end..end + 4].try_into().unwrap());
    let actual_crc = crc32fast::hash(data) as i32;
    if expected_crc != actual_crc {
        return Err(GeneralError(
            "Deletion vector checksum mismatch".to_string(),
        ));
    }
    Ok(data)
}

/// Deserialize the magic-prefixed RoaringBitmapArray into a 64-bit treemap of
/// deleted row indexes.
pub fn deserialize_dv_bitmap(data: &[u8]) -> Result<RoaringTreemap, ExecutionError> {
    if data.len() < 4 {
        return Err(GeneralError(
            "Deletion vector bitmap too short for magic number".to_string(),
        ));
    }
    let magic = i32::from_le_bytes(data[0..4].try_into().unwrap());
    let rest = &data[4..];
    match magic {
        PORTABLE_MAGIC => RoaringTreemap::deserialize_from(rest)
            .map_err(|e| GeneralError(format!("Invalid portable deletion vector bitmap: {e}"))),
        NATIVE_MAGIC => {
            if rest.len() < 4 {
                return Err(GeneralError(
                    "Native deletion vector bitmap missing count".to_string(),
                ));
            }
            let count = i32::from_le_bytes(rest[0..4].try_into().unwrap());
            if count < 0 {
                return Err(GeneralError(format!(
                    "Invalid RoaringBitmapArray length ({count} < 0)"
                )));
            }
            let mut pos = 4usize;
            let mut bitmaps = Vec::new();
            for key in 0..count as u32 {
                if rest.len() < pos + 4 {
                    return Err(GeneralError(
                        "Native deletion vector bitmap truncated".to_string(),
                    ));
                }
                let size = i32::from_le_bytes(rest[pos..pos + 4].try_into().unwrap());
                pos += 4;
                if size < 0 || rest.len() < pos + size as usize {
                    return Err(GeneralError(
                        "Native deletion vector bitmap truncated".to_string(),
                    ));
                }
                let bitmap = RoaringBitmap::deserialize_from(&rest[pos..pos + size as usize])
                    .map_err(|e| {
                        GeneralError(format!("Invalid deletion vector sub-bitmap: {e}"))
                    })?;
                pos += size as usize;
                if !bitmap.is_empty() {
                    bitmaps.push((key, bitmap));
                }
            }
            Ok(RoaringTreemap::from_bitmaps(bitmaps))
        }
        other => Err(GeneralError(format!(
            "Unexpected RoaringBitmapArray magic number {other}"
        ))),
    }
}

/// Translate deleted row indexes into a [`ParquetAccessPlan`]: fully-deleted
/// row groups become `Skip`, untouched groups stay `Scan`, and partially
/// deleted groups get a `RowSelection` selecting the complement of the deleted
/// rows. Page-index pruning later INTERSECTS with these selections, so DV
/// skips and page skips compose. When a file range is present, only its row groups acquire
/// selectors; skipped groups still advance the file-global deletion-vector positions.
pub fn build_access_plan(
    metadata: &ParquetMetaData,
    deleted: &RoaringTreemap,
    file_range: Option<&FileRange>,
) -> Result<ParquetAccessPlan, ExecutionError> {
    let mut plan = ParquetAccessPlan::new_all(metadata.num_row_groups());
    // Empty bitmaps create no selectors to avoid. Let the reader apply its ordinary range
    // pruning instead of doing an extra page-offset pass for this case.
    let file_range = file_range.filter(|_| !deleted.is_empty());
    let mut deleted_iter = deleted.iter();
    let mut next_deleted = deleted_iter.next();
    let mut group_start = 0u64;
    for (idx, row_group) in metadata.row_groups().iter().enumerate() {
        let num_rows = row_group.num_rows();
        // A corrupt footer can report a negative row count. `num_rows as u64` would otherwise
        // wrap it into a huge positive value, silently corrupting every row-group boundary
        // computed from `group_start`/`group_end` below (and therefore which deleted row indexes
        // land in which row group) instead of failing loudly.
        if num_rows < 0 {
            return Err(GeneralError(format!(
                "Parquet footer reports a negative row count ({num_rows}) for row group {idx}"
            )));
        }
        let num_rows = num_rows as u64;
        let group_end = group_start.checked_add(num_rows).ok_or_else(|| {
            GeneralError(format!(
                "Parquet footer row counts overflow at row group {idx} ({group_start} + {num_rows})"
            ))
        })?;
        // Match DataFusion's prune_by_range: dictionary-page start takes precedence over
        // data-page start, and FileRange is half-open. Keep an entry for every row group and
        // advance file-global row positions even when this split cannot read the group.
        if file_range.is_some_and(|range| {
            let column = row_group.column(0);
            let offset = column
                .dictionary_page_offset()
                .unwrap_or_else(|| column.data_page_offset());
            !range.contains(offset)
        }) {
            plan.skip(idx);
            group_start = group_end;
            continue;
        }

        // Seeking skips deletion positions from preceding, excluded groups without visiting
        // each one. The pinned Roaring implementation also handles absent 32-bit containers.
        if next_deleted.is_some_and(|row| row < group_start) {
            deleted_iter.advance_to(group_start);
            next_deleted = deleted_iter.next();
        }
        let mut selectors: Vec<RowSelector> = Vec::new();
        let mut cursor = group_start;
        let mut deleted_in_group = 0u64;
        while let Some(row) = next_deleted.filter(|row| *row < group_end) {
            next_deleted = deleted_iter.next();
            deleted_in_group += 1;
            if row > cursor {
                selectors.push(RowSelector::select((row - cursor) as usize));
            }
            // Merge runs of consecutive deleted rows into one skip.
            match selectors.last_mut() {
                Some(last) if last.skip => last.row_count += 1,
                _ => selectors.push(RowSelector::skip(1)),
            }
            cursor = row + 1;
        }
        if deleted_in_group == num_rows && num_rows > 0 {
            plan.skip(idx);
        } else if deleted_in_group > 0 {
            if group_end > cursor {
                selectors.push(RowSelector::select((group_end - cursor) as usize));
            }
            plan.scan_selection(idx, RowSelection::from(selectors));
        }
        group_start = group_end;
    }
    // Validate against the whole file even when this split excludes the final groups.
    // A deleted index beyond the file's total row count means the DV does not belong to this
    // file. Checking the maximum also catches corruption beyond an absent Roaring container.
    if let Some(row) = deleted.max().filter(|row| *row >= group_start) {
        return Err(GeneralError(format!(
            "Deletion vector marks row {row} but the file only has {group_start} rows"
        )));
    }
    Ok(plan)
}

/// Verify a decoded deletion vector's row count matches the descriptor's
/// declared `cardinality`, mirroring Delta's JVM reader
/// (`StoredBitmap.validateCardinality`). The CRC and framing checks catch
/// corruption but not a stale, otherwise well-formed bitmap whose row count
/// no longer matches the descriptor -- that would silently under- or
/// over-delete rows.
fn validate_cardinality(
    file_path: &str,
    expected: i64,
    deleted: &RoaringTreemap,
) -> Result<(), ExecutionError> {
    let actual = deleted.len();
    if actual != expected as u64 {
        return Err(GeneralError(format!(
            "Deletion vector for {file_path} has cardinality mismatch: descriptor says {expected}, decoded bitmap has {actual} deleted rows"
        )));
    }
    Ok(())
}

/// One data file plus everything needed to apply its deletion vector. The
/// file's size comes from `file.object_meta.size` (built by the planner from
/// the proto's `file_size`).
///
/// `data_store` and `dv_store` are resolved by the caller *before* entering
/// the async `attach_access_plans` runtime (see its doc comment): building an
/// object store is sync I/O that, for a cold S3 authority, internally issues
/// its own `Handle::block_on` calls, which panics if nested inside another
/// `block_on`. Resolving up front means this module never constructs a
/// store itself.
pub struct DvScanFile {
    pub file: PartitionedFile,
    /// Full URL of the data file (proto `file_path`).
    pub file_path: String,
    pub dv: Option<DeltaSparkDvDescriptor>,
    /// Object store for `file_path`, pre-resolved by the caller. Only read
    /// when `dv` is `Some` (files without a deletion vector never open their
    /// footer here), but every file carries one so the struct's shape
    /// doesn't depend on whether a deletion vector is present.
    pub data_store: Arc<dyn ObjectStore>,
    /// Store and within-store path for an on-disk deletion vector's absolute
    /// path, pre-resolved by the caller. `None` when the file has no
    /// deletion vector or the deletion vector is stored inline.
    pub dv_store: Option<(Arc<dyn ObjectStore>, Path)>,
}

/// Execution-memory-pool reservation covering one file's expanded DV row selectors across
/// their *entire* lifetime attached to a scan -- from `build_access_plan`'s construction
/// through DataFusion's reader normalizing the attached [`ParquetAccessPlan`]
/// (`create_initial_plan`'s deep clone plus the reader's transient copies; see
/// [`reader_peak_bytes`]) -- attached to the file's [`PartitionedFile`]
/// extensions alongside its [`ParquetAccessPlan`]. The reservation's lifetime is tied to the
/// `PartitionedFile` it is attached to, so it is released back to the pool exactly when the
/// plan is dropped (query completion or an early-terminated scan), never held open longer.
/// Every file in one [`attach_access_plans`] call draws its reservation from the same
/// registered consumer, so the pool counts one consumer for the partition while any of those
/// files is alive, not one per file. Newtype-wrapped so it occupies its own slot in the
/// multi-slot, type-keyed `extensions` map (`datafusion_common::extensions::Extensions`)
/// alongside the plan, rather than a bare `MemoryReservation` colliding with one some other
/// extension might attach.
pub struct DvAccessPlanReservation(pub MemoryReservation);

/// Total number of [`RowSelector`]s materialized across `plan`'s per-row-group
/// selections (`RowGroupAccess::Selection`); `Scan`/`Skip` row groups
/// contribute none. An alternating deleted/retained bitmap produces one
/// non-coalescing selector per row (see [`reader_peak_bytes`]'s doc comment
/// for the worst-case accounting), so this count -- not the deletion
/// vector's cardinality -- is the thing that must be bounded and reserved
/// against the execution memory pool.
fn total_selectors(plan: &ParquetAccessPlan) -> usize {
    plan.inner()
        .iter()
        .map(|access| match access {
            RowGroupAccess::Selection(selection) => selection.iter().count(),
            _ => 0,
        })
        .sum()
}

/// Multiplier bounding the peak allocation live *during construction* of one
/// file's [`RowSelection`]s, relative to the conservative selector-count
/// bound `S = 2 * cardinality + num_row_groups` (one non-coalescing selector
/// per deleted row in the worst-case alternating pattern, doubled, plus up to
/// one extra boundary selector per row group). Split `S` into `r`, the
/// selectors already retained from row groups `build_access_plan` has
/// finished, and `c`, the selectors accumulated so far in the current row
/// group's source `Vec`; `r` and `c` partition the selectors counted toward
/// `S`, so `r + c <= S` always. While the current group is being built, the
/// `Vec`'s doubling growth strategy can leave its backing allocation at up to
/// `2 * c` (the next power-of-two capacity above `c`). Once the group
/// finishes, `RowSelection::from(Vec)` (parquet's `FromIterator` impl,
/// `with_capacity` + copy) builds a second, separate `Vec` of size `c` from
/// that source while the source is still alive, so at the moment the copy
/// begins, the retained selectors, the current group's doubled source `Vec`,
/// and the copy are all live simultaneously: `r + 2c + c = r + 3c`. Since
/// `r >= 0`, `r + 3c <= 3r + 3c = 3(r + c) <= 3S`. 3x covers that peak.
const CONSTRUCTION_PEAK_FACTOR: usize = 3;

/// Upper bound on how much larger a `Vec`'s backing allocation can be than its element count
/// after being built by repeated pushes: `std`'s doubling growth strategy never leaves a `Vec`
/// of `n` elements with a backing allocation larger than the next power of two above `n`, which
/// is at most `2 * n` for any `n >= 1`.
const VEC_GROWTH_CAPACITY_FACTOR: usize = 2;

/// `RawVec`'s minimum non-zero capacity for element sizes `<= 1024` bytes ([`RowSelector`] is
/// 16 bytes on 64-bit platforms: a `usize` row count plus a padded `bool`). Applied once per
/// row group (or per contiguous run of row groups) a fresh `from_fn`/`FlatMap`-driven `Vec`
/// gets built for (see [`reader_peak_bytes`]), so even a group or run whose true selector count
/// is tiny still pays this floor.
const MIN_VEC_CAPACITY_SELECTORS: usize = 4;

/// Conservative upper bound, in bytes, on the peak allocation live while DataFusion's reader
/// normalizes one file's attached [`ParquetAccessPlan`]. This, not the plan's own retained
/// selector bytes, is what the steady-state reservation must cover. Three allocations can be
/// live at once:
///
/// 1. **Attached original** (`selectors`, exact): `create_initial_plan` deep-clones the plan
///    while the original stays reachable from the file's `extensions`. The original's `Vec`s
///    have no excess capacity, because `RowSelection::from(Vec<RowSelector>)` (what
///    `build_access_plan` uses) is a `with_capacity(len)` copy.
/// 2. **The clone** (`<= VEC_GROWTH_CAPACITY_FACTOR * selectors + MIN_VEC_CAPACITY_SELECTORS *
///    num_row_groups`): exact unless page-index pruning fires. When it does,
///    `PagePruningAccessPlanFilter` (via `access_plan.rs`'s `scan_selection`) replaces each of
///    the clone's `RowGroupAccess::Selection`s with `RowSelection::intersection`'s output,
///    which `intersect_row_selections` builds with a `from_fn` generator whose `size_hint()` is
///    `(0, None)`. Each row group's `Vec` therefore starts empty and doubles as it grows, and
///    since row groups are intersected independently the capacity floor is paid per row group.
/// 3. **The decoder's copies** (`<= selectors`, exact): the opener moves each row group's
///    selection out of the clone into the push decoder, so no file-level selection is built.
///    The decoder clones the queued row groups' selections in `peek_next_row_group`, at each
///    row-group boundary, and clones the active row group's selection when it starts reading
///    it. `Vec::clone` allocates exactly the length, and the two copies never hold the same
///    row group, so together they are at most `selectors`.
///
/// The formula charges term 3 as `VEC_GROWTH_CAPACITY_FACTOR * (selectors + num_row_groups) +
/// MIN_VEC_CAPACITY_SELECTORS * num_row_groups`, which is more than the decoder's copies need.
/// That is the size of the file-level combined selection an earlier reader built, and the
/// measured peaks below were taken on that reader. Tightening it needs a measurement of the
/// current reader (#7766).
///
/// In bytes, with the constants above: `(5 * selectors + 10 * num_row_groups) *
/// size_of::<RowSelector>()`. Checked against two measured worst cases:
///
/// - No page-index pruning (term 2 stays exact): one 2,000,000-row group, 1,000,000
///   alternating deletions, `selectors = 2,000,000`. Measured allocator peak 97,554,457 B, of
///   which the three terms account for 97,554,432 B (a 25 B residue is unattributed). This
///   bound gives 160,000,160 B, looser because it must also cover the next case.
/// - Page-index pruning fires against the clone: one 1,048,577-row group, `selectors =
///   1,048,577`. Measured peak 83,886,096 B; this bound gives 83,886,320 B, a deliberately
///   tight 224 B margin since this case drives the bound.
///
/// Uses checked arithmetic: a count large enough to overflow `usize` means corrupt or malicious
/// input and is reported as an error rather than a panic.
fn reader_peak_bytes(selectors: usize, num_row_groups: usize) -> Result<usize, ExecutionError> {
    let overflow = || {
        GeneralError(format!(
            "Deletion vector reader-peak bound overflowed for {selectors} selectors and \
             {num_row_groups} row groups"
        ))
    };
    // Term 1: the attached original -- exact, untouched by page-index pruning (only the clone
    // is ever intersected; see the doc comment above).
    let attached_term = selectors;
    // Term 2: the clone, bounded as if page-index pruning DID fire against every row group
    // (safe even when it doesn't: term 2's bound is always >= `selectors`, so it never
    // undershoots the exact case either).
    let clone_growth = selectors
        .checked_mul(VEC_GROWTH_CAPACITY_FACTOR)
        .ok_or_else(overflow)?;
    let clone_floor = num_row_groups
        .checked_mul(MIN_VEC_CAPACITY_SELECTORS)
        .ok_or_else(overflow)?;
    let clone_term = clone_growth.checked_add(clone_floor).ok_or_else(overflow)?;
    // Term 3: the decoder's copies, charged as a file-level combined selection (see above).
    let combined_growth = selectors
        .checked_mul(VEC_GROWTH_CAPACITY_FACTOR)
        .ok_or_else(overflow)?;
    let combined_floor = num_row_groups
        .checked_mul(MIN_VEC_CAPACITY_SELECTORS + VEC_GROWTH_CAPACITY_FACTOR)
        .ok_or_else(overflow)?;
    let combined_term = combined_growth
        .checked_add(combined_floor)
        .ok_or_else(overflow)?;

    let selector_bound = attached_term
        .checked_add(clone_term)
        .and_then(|sum| sum.checked_add(combined_term))
        .ok_or_else(overflow)?;
    selector_bound
        .checked_mul(size_of::<RowSelector>())
        .ok_or_else(overflow)
}

/// Upper bound, in [`RowSelector`]s, on how many extra selectors the parquet reader's
/// page-index pruning can add on top of the deletion vector's own selection when normalizing
/// one file, from that file's already-fetched [`ParquetMetaData`].
///
/// `intersect_row_selections` (parquet's `selection.rs`), which combines a page-pruning
/// selection with the deletion vector's selection, is a `from_fn` generator whose
/// `size_hint()` is `(0, None)`: for inputs of length `a` and `b`, its output can have up to
/// `a + b` selectors -- longer than either input. Bounding the page-pruning side of that sum
/// requires knowing how many selectors a page-index-derived selection could produce: at most
/// two per data page (one skip, one select, in the worst case of alternating page-level
/// pruning decisions), summed over every column of every row group.
///
/// Returns `0` when `metadata` carries no offset index (`metadata.offset_index()` is `None`).
/// This is provably safe, not merely a convenient default: page-index pruning cannot produce a
/// page-level selection without the offset index to locate pages by, so there are no
/// page-pruning selectors to bound. The offset index is fetched with
/// `PageIndexPolicy::Optional` from the same `FileMetadataCache` entry the scan's reader later
/// reopens (see [`fetch_footer`]), so this function observes exactly what the reader will see.
///
/// Uses checked arithmetic throughout for the same reason as [`admission_bound_bytes`].
fn page_selection_bound_selectors(metadata: &ParquetMetaData) -> Result<usize, ExecutionError> {
    if !metadata
        .page_index()
        .is_some_and(|page_index| page_index.has_offset_indexes())
    {
        return Ok(0);
    }
    let overflow = || {
        GeneralError(
            "Deletion vector page-selection bound overflowed while summing offset-index page \
             locations"
                .to_string(),
        )
    };
    let mut total_page_locations = 0usize;
    for (row_group_idx, row_group) in metadata.row_groups().iter().enumerate() {
        let page_index = metadata.page_index_for_row_group(row_group_idx);
        for column_idx in 0..row_group.num_columns() {
            if let Some(column) = page_index.offset_index(column_idx) {
                total_page_locations = total_page_locations
                    .checked_add(column.page_locations().len())
                    .ok_or_else(overflow)?;
            }
        }
    }
    total_page_locations.checked_mul(2).ok_or_else(overflow)
}

/// Execution-memory-pool admission bound, in bytes, for one file's deletion-vector access
/// plan -- reserved *before* calling `build_access_plan` (see [`attach_access_plan`]'s
/// pre-reserve call site) to cover the larger of two peaks live at different points in the
/// plan's lifetime. In practice the reader-normalization peak below dominates the construction
/// peak unconditionally for any non-trivial input (`reader_peak_bytes(S, G) = (5S + 10G) *
/// size_of::<RowSelector>()` always exceeds `CONSTRUCTION_PEAK_FACTOR * S *
/// size_of::<RowSelector>() = 3S * size_of::<RowSelector>()` once `S >= 1`, since the `5S` term
/// alone already exceeds `3S`); the construction term is retained as a documented floor rather
/// than dropped, since it is cheap to compute and keeps this bound correct even if the reader's
/// growth factors ever shrink below construction's.
///
/// - **Construction peak** (`CONSTRUCTION_PEAK_FACTOR * S`, see that constant's doc comment):
///   live while `build_access_plan` builds the plan's `RowSelection`s. Construction's
///   transient allocations fully unwind before `build_access_plan` returns, so this peak never
///   overlaps the reader-normalization peak below.
/// - **Reader-normalization peak** (`reader_peak_bytes(S + page_bound_selectors,
///   num_row_groups)`, see that function): live later, once DataFusion's reader normalizes the
///   attached plan. `S = 2 * cardinality + num_row_groups` is the same conservative bound on
///   the plan's final retained selector count used for the construction peak -- it provably
///   bounds `R = total_selectors(&plan)` (`R <= S`, from `build_access_plan`'s
///   one-non-coalescing-selector-per-deleted-row worst case plus one boundary selector per row
///   group), so `S + page_bound_selectors` bounds `R` after page-index inflation the same way
///   `S` bounds `R` before it.
///
/// These two peaks never overlap in time, so `max` -- not `sum` -- is the correct combinator:
/// reserving their sum would over-reserve for no safety benefit.
///
/// Deliberately not clamped by the file's total row count here, unlike the reader-peak target
/// `attach_access_plan` resizes down to after construction (see that call site): `S`'s
/// `+ num_row_groups` boundary term is a worst-case padding margin that can legitimately exceed
/// the total row count for a small, heavily-deleted file, and admission sizing has no actual
/// retained-selector count yet to clamp against -- only after construction, once `R` is known,
/// is clamping to the total row count both meaningful and strictly tighter. Leaving this bound
/// unclamped only ever makes admission more conservative, never less safe.
///
/// Uses checked arithmetic throughout: a cardinality, row-group count, or page bound large
/// enough to overflow `usize` while computing this bound indicates a corrupted or malicious
/// descriptor, reported as a clean error rather than panicking.
fn admission_bound_bytes(
    cardinality: i64,
    num_row_groups: usize,
    page_bound_selectors: usize,
) -> Result<usize, ExecutionError> {
    let overflow = || {
        GeneralError(format!(
            "Deletion vector admission bound overflowed for cardinality {cardinality}, \
             {num_row_groups} row groups, and page bound {page_bound_selectors} selectors"
        ))
    };
    let cardinality_usize = usize::try_from(cardinality).map_err(|_| overflow())?;
    // S: the conservative bound on the plan's final *retained* selector count (what
    // `total_selectors(&plan)` cannot exceed) -- unchanged from the pre-existing
    // construction-only bound this function replaces.
    let s = cardinality_usize
        .checked_mul(2)
        .and_then(|doubled| doubled.checked_add(num_row_groups))
        .ok_or_else(overflow)?;

    let construction_bytes = s
        .checked_mul(size_of::<RowSelector>())
        .and_then(|bytes| bytes.checked_mul(CONSTRUCTION_PEAK_FACTOR))
        .ok_or_else(overflow)?;

    let s_plus_page = s.checked_add(page_bound_selectors).ok_or_else(overflow)?;
    let reader_bytes = reader_peak_bytes(s_plus_page, num_row_groups)?;

    Ok(construction_bytes.max(reader_bytes))
}

/// Upper bound on files resolved concurrently per partition. A file with an
/// on-disk DV reads its DV blob and its footer at the same time, so up to 8
/// files and two small ranged reads each are in flight: enough fan-out to hide
/// object-store latency without flooding the store client.
const DV_FETCH_CONCURRENCY: usize = 8;

/// Called via `block_on` at plan-creation time on the executor task: DV blobs
/// are small ranged reads and footers are needed to learn row-group
/// boundaries. Files are fetched concurrently (bounded by
/// [`DV_FETCH_CONCURRENCY`]) with input order preserved, and an on-disk DV's
/// blob read overlaps its file's footer read. When both reads of a file fail,
/// the first error to complete is returned. Footer fetches go
/// through the scan's shared FileMetadataCache, so the scan's subsequent open
/// of the same file is served from cache. That reuse relies on each input
/// [`PartitionedFile`] being returned as-is (only `with_extension` applied),
/// never rebuilt: the scan later looks the entry up by `data_store_url` and
/// this exact `object_meta`.
///
/// Deliberately takes no object-store options map and imports no
/// store-construction helper: every [`DvScanFile`] arrives with its stores
/// already resolved by the caller (see its doc comment), so this async path
/// structurally cannot build an object store -- only `runtime_env` is still
/// threaded through, for the shared `FileMetadataCache` and the execution
/// `MemoryPool` each expanded access plan's row selectors are reserved
/// against -- see [`DvAccessPlanReservation`].
///
/// Registers one memory consumer for the whole call and hands every DV'd file
/// its own empty reservation from that one registration. The per-file grow,
/// resize and release stay as they are, but the pool sees one consumer for the
/// partition rather than one per file. A partition can have thousands of DV'd
/// files, and the pool keeps an entry for every registered consumer, as does
/// `TrackConsumersPool` (whose out-of-memory report lists the ten consumers
/// holding the most), so one consumer per file would grow those maps with the
/// number of files and fill the report with this one operator's files. The
/// reservations live in the returned files until the task ends. The
/// registration itself is dropped when the last file holding a reservation from
/// it is dropped. When no file carries a DV, it is dropped when this call
/// returns.
pub async fn attach_access_plans(
    runtime_env: Arc<RuntimeEnv>,
    data_store_url: &ObjectStoreUrl,
    files: Vec<DvScanFile>,
) -> Result<Vec<PartitionedFile>, ExecutionError> {
    let metadata_cache = store_metadata_cache(&runtime_env, data_store_url);
    let partition_reservation =
        MemoryConsumer::new("DeltaDeletionVectorAccessPlan").register(&runtime_env.memory_pool);
    futures::stream::iter(files)
        .map(|scan_file| {
            attach_access_plan(
                Arc::clone(&metadata_cache),
                &partition_reservation,
                scan_file,
            )
        })
        .buffered(DV_FETCH_CONCURRENCY)
        .try_collect()
        .await
}

/// Decode a deletion vector's bitmap bytes and check them against the descriptor's cardinality.
fn decode_dv(
    file_path: &str,
    data: &[u8],
    cardinality: i64,
) -> Result<RoaringTreemap, ExecutionError> {
    let deleted = deserialize_dv_bitmap(data)
        .map_err(|e| GeneralError(format!("Invalid deletion vector for {file_path}: {e}")))?;
    validate_cardinality(file_path, cardinality, &deleted)?;
    Ok(deleted)
}

/// Fetch the data file's footer through the scan's shared FileMetadataCache, with the page
/// index loaded eagerly and the scan's metadata size hint (mirroring
/// EagerPageIndexReaderFactory): the one fetch here also serves the subsequent data-file open,
/// so DV files pay no extra footer round-trip. The entry is keyed by the store URL and the
/// file's location, so it serves the scan only when `metadata_cache` is the view for the URL
/// the scan passes to `init_datasource_exec`.
async fn fetch_footer(
    metadata_cache: Arc<FileMetadataCache>,
    data_store: &dyn ObjectStore,
    file: &PartitionedFile,
    file_path: &str,
) -> Result<Arc<ParquetMetaData>, ExecutionError> {
    DFParquetMetadata::new(data_store, &file.object_meta)
        .with_file_metadata_cache(Some(metadata_cache))
        .with_page_index_policy(Some(PageIndexPolicy::Optional))
        .with_metadata_size_hint(Some(crate::parquet::parquet_exec::METADATA_SIZE_HINT))
        .fetch_metadata()
        .await
        .map_err(|e| GeneralError(format!("Failed to read parquet footer of {file_path}: {e}")))
}

/// Resolve one file's deletion vector into an attached [`ParquetAccessPlan`];
/// files without a DV pass through untouched. `partition_reservation` is the
/// call's one registered consumer, and a DV'd file takes an empty reservation
/// from it rather than registering a consumer of its own.
async fn attach_access_plan(
    metadata_cache: Arc<FileMetadataCache>,
    partition_reservation: &MemoryReservation,
    scan_file: DvScanFile,
) -> Result<PartitionedFile, ExecutionError> {
    let DvScanFile {
        file,
        file_path,
        dv,
        data_store,
        dv_store,
    } = scan_file;
    let dv = match dv {
        Some(dv) => dv,
        None => return Ok(file),
    };
    // Delta's canonical `DeletionVectorDescriptor.EMPTY`: inline storage, empty
    // payload, size 0, cardinality 0. Spark's reader returns all rows for it;
    // decoding would fail (the empty payload is too short for a magic
    // number), so pass the file through unchanged before attempting to read it.
    if dv.cardinality == 0 && dv.size_in_bytes == 0 {
        return Ok(file);
    }
    if dv.size_in_bytes < 0 {
        return Err(GeneralError(format!(
            "Deletion vector for {file_path} has negative size {}",
            dv.size_in_bytes
        )));
    }
    if dv.cardinality < 0 {
        return Err(GeneralError(format!(
            "Deletion vector for {file_path} has negative cardinality {}",
            dv.cardinality
        )));
    }

    let (metadata, deleted) = if let Some(inline) = dv.inline_data {
        // No bitmap read to overlap: a corrupt payload fails before the footer is read.
        check_inline_payload_size(&file_path, &inline, dv.size_in_bytes)?;
        let deleted = decode_dv(&file_path, &inline, dv.cardinality)?;
        let metadata = fetch_footer(metadata_cache, data_store.as_ref(), &file, &file_path).await?;
        (metadata, deleted)
    } else if let Some(dv_path) = &dv.absolute_path {
        let offset = dv
            .offset
            .ok_or_else(|| GeneralError("On-disk deletion vector missing offset".into()))?;
        if offset < 0 {
            return Err(GeneralError(format!(
                "Deletion vector for {file_path} has negative offset {offset}"
            )));
        }
        let offset = offset as u64;
        // [i32 BE size][data: size_in_bytes][i32 BE crc]
        let framed_len = 4 + dv.size_in_bytes as u64 + 4;
        let (store, dv_store_path) = dv_store.ok_or_else(|| {
            GeneralError(format!(
                "Deletion vector for {file_path} has an absolute path but no pre-resolved object store"
            ))
        })?;
        let dv_read = async {
            let blob = store
                .get_range(&dv_store_path, offset..offset + framed_len)
                .await
                .map_err(|e| {
                    GeneralError(format!("Failed to read deletion vector {dv_path}: {e}"))
                })?;
            decode_dv(
                &file_path,
                unframe_dv_blob(&blob, dv.size_in_bytes as usize)?,
                dv.cardinality,
            )
        };
        // The footer needs nothing from the DV, so both reads are in flight at once. The
        // footer is polled first so its request goes out first.
        futures::try_join!(
            fetch_footer(metadata_cache, data_store.as_ref(), &file, &file_path),
            dv_read
        )?
    } else {
        return Err(GeneralError(
            "Deletion vector descriptor has neither inline data nor a path".into(),
        ));
    };
    let row_counts: Vec<i64> = metadata
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .collect();

    // Pre-reserve the admission bound *before* calling build_access_plan: this bound covers
    // both construction's own transient peak AND the larger peak DataFusion's reader hits
    // later while reading the attached plan (`create_initial_plan`'s deep clone plus the
    // decoder's copies of the selections) -- see admission_bound_bytes and
    // reader_peak_bytes. Reserving first means a rejection happens before any large `Vec` is
    // allocated, not after -- see reader_peak_bytes's doc comment for the measured worst
    // cases. The error message names this as a construction-phase rejection (contains
    // "construct"), textually distinct from the steady-state message below, so callers/logs
    // can tell which phase failed.
    let page_bound_selectors = page_selection_bound_selectors(&metadata)?;
    let admission_bytes =
        admission_bound_bytes(dv.cardinality, row_counts.len(), page_bound_selectors)?;
    let reservation = partition_reservation.new_empty();
    reservation.try_grow(admission_bytes).map_err(|e| {
        GeneralError(format!(
            "Deletion vector access plan for {file_path} needs up to {admission_bytes} \
             bytes to construct, exceeding the execution memory pool: {e}"
        ))
    })?;

    let plan = build_access_plan(&metadata, &deleted, file.range.as_ref())
        .map_err(|e| GeneralError(format!("Invalid deletion vector for {file_path}: {e}")))?;

    // Shrink the reservation to the reader-lifecycle steady state now that construction's
    // transient peak has passed: the peak DataFusion's reader hits later while normalizing
    // this file's attached plan (see reader_peak_bytes), not merely the plan's own retained
    // selector bytes. `Rp_bound` bounds the selector count the reader will see after
    // page-index pruning inflates the deletion vector's own selection: this plan's actual
    // retained selector count (`R = total_selectors(&plan)`) plus `page_bound_selectors`,
    // clamped to the file's total row count -- a RowSelection can never carry more than one
    // selector per row, so `total_rows` independently bounds the reader's true selector count
    // regardless of how loose `R + page_bound_selectors` is.
    //
    // NEVER-GROWS PROOF (this call always shrinks -- never fails): `R <= S` (established by
    // `build_access_plan`'s worst case, the same invariant `admission_bound_bytes` relies on
    // for its own `S`), so `Rp_bound = min(R + page_bound_selectors, total_rows) <=
    // R + page_bound_selectors <= S + page_bound_selectors` -- the exact quantity
    // `admission_bound_bytes` fed into `reader_peak_bytes` when computing the reservation
    // already made above. `reader_peak_bytes` is monotone non-decreasing in its first
    // argument (all three terms of its sum scale with `selectors`, `num_row_groups`, or
    // both), so
    // `reader_peak_bytes(Rp_bound, num_row_groups) <=
    // reader_peak_bytes(S + page_bound_selectors, num_row_groups) <= admission_bytes`.
    // `try_resize` is still used (rather than the infallible `resize`) so a violation of that
    // invariant surfaces as a clean error instead of an internal panic.
    let selector_count = total_selectors(&plan);
    let total_rows: usize = row_counts
        .iter()
        .try_fold(0usize, |sum, &n| {
            usize::try_from(n).ok().and_then(|n| sum.checked_add(n))
        })
        .ok_or_else(|| {
            GeneralError(format!(
                "Deletion vector total row count negative or overflowed usize for {file_path}"
            ))
        })?;
    let reader_selector_bound = selector_count
        .checked_add(page_bound_selectors)
        .ok_or_else(|| {
            GeneralError(format!(
                "Deletion vector reader-peak bound overflowed for {file_path} while adding the \
                 page-index inflation term"
            ))
        })?
        .min(total_rows);
    let retained_bytes_bound = reader_peak_bytes(reader_selector_bound, row_counts.len())?;
    reservation.try_resize(retained_bytes_bound).map_err(|e| {
        GeneralError(format!(
            "Deletion vector access plan for {file_path} retains {selector_count} row \
             selectors, needing up to {retained_bytes_bound} bytes at the reader's \
             normalization peak, exceeding the execution memory pool: {e}"
        ))
    })?;

    // Keyed by concrete type: the parquet opener looks up
    // `extensions.get::<ParquetAccessPlan>()`, so the plan must be stored
    // as ParquetAccessPlan itself, NOT wrapped in an Arc (which would key
    // it as Arc<ParquetAccessPlan> and silently skip DV application). The
    // reservation occupies its own slot (`DvAccessPlanReservation`, keyed
    // separately by its own concrete type) alongside it -- `extensions` is
    // a multi-slot, type-keyed map (`datafusion_common::extensions`), not a
    // single-slot table, so the two coexist without conflict and are
    // dropped together.
    Ok(file
        .with_extension(plan)
        .with_extension(DvAccessPlanReservation(reservation)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;

    /// The URL the tests' data store is taken to be registered under.
    fn test_store_url() -> ObjectStoreUrl {
        ObjectStoreUrl::local_filesystem()
    }

    fn metadata_with_page_offsets(
        row_counts: &[i64],
        offsets: &[(i64, Option<i64>)],
    ) -> ParquetMetaData {
        use parquet::basic::Type;
        use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData, RowGroupMetaData};
        use parquet::schema::types::{SchemaDescriptor, Type as SchemaType};

        assert_eq!(row_counts.len(), offsets.len());
        let field = Arc::new(
            SchemaType::primitive_type_builder("id", Type::INT64)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            SchemaType::group_type_builder("schema")
                .with_fields(vec![field])
                .build()
                .unwrap(),
        );
        let descriptor = Arc::new(SchemaDescriptor::new(schema));
        let row_groups = row_counts
            .iter()
            .zip(offsets)
            .map(|(&count, &(data_offset, dictionary_offset))| {
                RowGroupMetaData::builder(Arc::clone(&descriptor))
                    .set_num_rows(count)
                    .set_column_metadata(vec![ColumnChunkMetaData::builder(descriptor.column(0))
                        .set_data_page_offset(data_offset)
                        .set_dictionary_page_offset(dictionary_offset)
                        .build()
                        .unwrap()])
                    .build()
                    .unwrap()
            })
            .collect();
        // Tests validate row-group counts, including corruption; do not sum them here.
        let file_metadata = FileMetaData::new(1, 0, None, None, descriptor, None);
        ParquetMetaData::new(file_metadata, row_groups)
    }

    fn full_file_access_plan(
        row_counts: &[i64],
        deleted: &RoaringTreemap,
    ) -> Result<ParquetAccessPlan, ExecutionError> {
        build_access_plan(
            &metadata_with_page_offsets(row_counts, &vec![(0, None); row_counts.len()]),
            deleted,
            None,
        )
    }

    /// Mirror the pre-resolution `plan_delta_spark_scan` does before entering
    /// `attach_access_plans`: resolve `url`'s object store and within-store
    /// path via the same helper the production code path uses, outside any
    /// async runtime, exactly as `DvScanFile` requires.
    fn resolve_store(runtime_env: &Arc<RuntimeEnv>, url: &str) -> (Arc<dyn ObjectStore>, Path) {
        use crate::parquet::parquet_support::prepare_object_store_with_configs;
        let (store_url, path, _) = prepare_object_store_with_configs(
            Arc::clone(runtime_env),
            url.to_string(),
            &std::collections::HashMap::new(),
        )
        .unwrap();
        let store = runtime_env.object_store(&store_url).unwrap();
        (store, path)
    }

    /// Build a one-column (`id: Int64`), `num_rows`-row batch (values `0..num_rows`), shared by
    /// every parquet-writing helper below.
    fn sequential_int64_batch(num_rows: i64) -> (Arc<Schema>, RecordBatch) {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field};
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..num_rows))],
        )
        .unwrap();
        (schema, batch)
    }

    /// Write a one-column parquet file with rows 0..num_rows using explicit `props`; returns
    /// its size.
    fn write_parquet_with_properties(
        path: &std::path::Path,
        num_rows: i64,
        props: WriterProperties,
    ) -> i64 {
        let (schema, batch) = sequential_int64_batch(num_rows);
        let out = std::fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        std::fs::metadata(path).unwrap().len() as i64
    }

    /// Write a one-column parquet file with rows 0..num_rows; returns its size.
    fn write_parquet(path: &std::path::Path, num_rows: i64) -> i64 {
        write_parquet_with_properties(path, num_rows, WriterProperties::default())
    }

    /// Write a two-row-group parquet file (`2 * rows_per_group` total rows, split evenly via
    /// an explicit `max_row_group_size`); returns its size. Used by tests exercising
    /// term 3's per-`Scan`-group boundary-selector term.
    fn write_two_row_groups(path: &std::path::Path, rows_per_group: i64) -> i64 {
        write_parquet_with_properties(
            path,
            rows_per_group * 2,
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows_per_group as usize))
                .build(),
        )
    }

    /// Read `path`'s full [`ParquetMetaData`], including the page index, exactly as this
    /// module's own footer fetch does (`PageIndexPolicy::Optional`) -- synchronously, for test
    /// setup that needs the real metadata before entering `attach_access_plans`' async path.
    fn read_metadata_with_page_index(path: &std::path::Path) -> ParquetMetaData {
        let file = std::fs::File::open(path).unwrap();
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&file)
            .unwrap()
    }

    /// End-to-end over local files: inline and on-disk DVs resolve to attached
    /// access plans, non-DV files pass through untouched, and the output keeps
    /// the input's file order (which concurrent fetching must preserve).
    #[tokio::test]
    async fn attach_access_plans_resolves_dvs_and_preserves_order() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        let inline_deleted: RoaringTreemap = [0u64].into_iter().collect();
        let inline_data = portable_bytes(&inline_deleted);

        // On-disk DV file: 1 version byte, then two framed blobs back to back, so the second
        // one exercises the offset..offset+framed_len slice past the first.
        let ondisk_deleted: RoaringTreemap = [1u64].into_iter().collect();
        let ondisk_data = portable_bytes(&ondisk_deleted);
        let second_deleted: RoaringTreemap = [3u64].into_iter().collect();
        let second_data = portable_bytes(&second_deleted);
        let dv_file = dir.join("dv.bin");
        let mut dv_bytes = vec![1u8];
        dv_bytes.extend(frame(&ondisk_data));
        let second_offset = dv_bytes.len() as i32;
        dv_bytes.extend(frame(&second_data));
        std::fs::write(&dv_file, &dv_bytes).unwrap();

        let dv_for = |name: &str| match name {
            "f0" => Some(DeltaSparkDvDescriptor {
                storage_type: "i".to_string(),
                absolute_path: None,
                inline_data: Some(inline_data.clone()),
                offset: None,
                size_in_bytes: inline_data.len() as i32,
                cardinality: 1,
            }),
            "f2" => Some(DeltaSparkDvDescriptor {
                storage_type: "p".to_string(),
                absolute_path: Some(format!("file://{}", dv_file.display())),
                inline_data: None,
                offset: Some(1),
                size_in_bytes: ondisk_data.len() as i32,
                cardinality: 1,
            }),
            "f5" => Some(DeltaSparkDvDescriptor {
                storage_type: "p".to_string(),
                absolute_path: Some(format!("file://{}", dv_file.display())),
                inline_data: None,
                offset: Some(second_offset),
                size_in_bytes: second_data.len() as i32,
                cardinality: 1,
            }),
            // Delta's `DeletionVectorDescriptor.EMPTY`: inline storage, empty
            // payload, size 0, cardinality 0. Must pass through unchanged
            // without attempting to decode the (empty) payload.
            "f4" => Some(DeltaSparkDvDescriptor {
                storage_type: "i".to_string(),
                absolute_path: None,
                inline_data: Some(vec![]),
                offset: None,
                size_in_bytes: 0,
                cardinality: 0,
            }),
            _ => None,
        };

        let runtime_env = Arc::new(RuntimeEnv::default());
        let names = ["f0", "f1", "f2", "f3", "f4", "f5"];
        let files: Vec<DvScanFile> = names
            .iter()
            .map(|name| {
                let path = dir.join(format!("{name}.parquet"));
                let size = write_parquet(&path, 10);
                let file_path = format!("file://{}", path.display());
                let (data_store, _) = resolve_store(&runtime_env, &file_path);
                let dv = dv_for(name);
                let dv_store = dv
                    .as_ref()
                    .and_then(|d| d.absolute_path.as_deref())
                    .map(|dv_path| resolve_store(&runtime_env, dv_path));
                DvScanFile {
                    file: PartitionedFile::new(path.display().to_string(), size as u64),
                    file_path,
                    dv,
                    data_store,
                    dv_store,
                }
            })
            .collect();

        let out = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), files)
            .await
            .unwrap();

        assert_eq!(out.len(), names.len());
        for (file, name) in out.iter().zip(names) {
            assert!(
                file.object_meta
                    .location
                    .as_ref()
                    .ends_with(&format!("{name}.parquet")),
                "output order broken: expected {name}, got {}",
                file.object_meta.location
            );
            let plan = file.extensions.get::<ParquetAccessPlan>();
            match name {
                "f0" | "f2" | "f5" => {
                    let plan = plan.unwrap_or_else(|| panic!("{name} should carry an access plan"));
                    let deleted_row = match name {
                        "f0" => 0,
                        "f2" => 1,
                        _ => 3,
                    };
                    match &plan.inner()[0] {
                        RowGroupAccess::Selection(sel) => {
                            let selectors: Vec<RowSelector> = sel.clone().into();
                            let expected = if deleted_row == 0 {
                                vec![RowSelector::skip(1), RowSelector::select(9)]
                            } else {
                                vec![
                                    RowSelector::select(deleted_row),
                                    RowSelector::skip(1),
                                    RowSelector::select(9 - deleted_row),
                                ]
                            };
                            assert_eq!(selectors, expected, "{name}");
                        }
                        other => panic!("{name}: expected selection, got {other:?}"),
                    }
                }
                _ => assert!(plan.is_none(), "{name} should have no access plan"),
            }
        }

        // Footer reads must go through the shared FileMetadataCache so the scan's
        // subsequent open of the same file is served from cache instead of paying a
        // second footer round-trip. Files without a DV read no footer at all.
        let cache = store_metadata_cache(&runtime_env, &test_store_url());
        for (file, name) in out.iter().zip(names) {
            let cached = cache.get(&file.object_meta.location);
            match name {
                "f0" | "f2" | "f5" => assert!(
                    cached.is_some(),
                    "{name}: DV footer read should populate the shared metadata cache"
                ),
                _ => assert!(
                    cached.is_none(),
                    "{name}: no-DV file should not have fetched a footer"
                ),
            }
        }
    }

    /// Serialize a treemap in Delta's portable RoaringBitmapArray format
    /// (magic + RoaringTreemap wire form).
    fn portable_bytes(deleted: &RoaringTreemap) -> Vec<u8> {
        let mut data = PORTABLE_MAGIC.to_le_bytes().to_vec();
        deleted.serialize_into(&mut data).unwrap();
        data
    }

    /// Serialize values in Delta's "native" RoaringBitmapArray format.
    fn native_bytes(values: &[u64]) -> Vec<u8> {
        use std::collections::BTreeMap;
        let mut by_key: BTreeMap<u32, RoaringBitmap> = BTreeMap::new();
        for v in values {
            by_key
                .entry((v >> 32) as u32)
                .or_default()
                .insert(*v as u32);
        }
        let max_key = by_key.keys().max().copied().unwrap_or(0);
        let mut data = NATIVE_MAGIC.to_le_bytes().to_vec();
        data.extend(((max_key + 1) as i32).to_le_bytes());
        for key in 0..=max_key {
            let bitmap = by_key.remove(&key).unwrap_or_default();
            let mut bytes = Vec::new();
            bitmap.serialize_into(&mut bytes).unwrap();
            data.extend((bytes.len() as i32).to_le_bytes());
            data.extend(bytes);
        }
        data
    }

    fn frame(data: &[u8]) -> Vec<u8> {
        let mut blob = (data.len() as i32).to_be_bytes().to_vec();
        blob.extend_from_slice(data);
        blob.extend((crc32fast::hash(data) as i32).to_be_bytes());
        blob
    }

    #[test]
    fn portable_roundtrip_through_framing() {
        let deleted: RoaringTreemap = [1u64, 5, 6, 7, 1000, (3u64 << 32) + 42]
            .into_iter()
            .collect();
        let blob = frame(&portable_bytes(&deleted));
        let data = unframe_dv_blob(&blob, blob.len() - 8).unwrap();
        let decoded = deserialize_dv_bitmap(data).unwrap();
        assert_eq!(decoded, deleted);
    }

    #[test]
    fn native_format_decodes() {
        let values = [0u64, 2, 3, 100, (2u64 << 32) + 7];
        let decoded = deserialize_dv_bitmap(&native_bytes(&values)).unwrap();
        let expected: RoaringTreemap = values.into_iter().collect();
        assert_eq!(decoded, expected);
        // `native_bytes` emits an entry for every key up to the maximum, so key 1 is an empty
        // partition. The decoder must omit it without shifting key 2's partition index.
        let keys: Vec<u32> = decoded.bitmaps().map(|(key, _)| key).collect();
        assert_eq!(keys, vec![0, 2]);
    }

    #[test]
    fn native_decode_preserves_dense_bitmap_compression() {
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert_range(0..1_000_000);
        let compressed_size = bitmap.serialized_size();
        let mut bitmap_bytes = Vec::new();
        bitmap.serialize_into(&mut bitmap_bytes).unwrap();

        let mut data = NATIVE_MAGIC.to_le_bytes().to_vec();
        data.extend(1i32.to_le_bytes());
        data.extend((bitmap_bytes.len() as i32).to_le_bytes());
        data.extend(bitmap_bytes);

        let decoded = deserialize_dv_bitmap(&data).unwrap();
        let (_, decoded_bitmap) = decoded.bitmaps().next().unwrap();
        assert_eq!(decoded_bitmap.serialized_size(), compressed_size);

        // Dense native DVs now reach `build_access_plan`, so the same container must survive
        // plan construction. Group 0 (rows 0..600_000) is fully deleted and must be skipped;
        // group 1 (rows 600_000..1_200_000) has its first 400_000 rows deleted, leaving a
        // trailing run of 200_000 live rows to select.
        assert_eq!(decoded.len(), 1_000_000);
        let plan = full_file_access_plan(&[600_000, 600_000], &decoded).unwrap();
        assert_eq!(&plan.inner()[0], &RowGroupAccess::Skip);
        match &plan.inner()[1] {
            RowGroupAccess::Selection(sel) => {
                let selectors: Vec<RowSelector> = sel.clone().into();
                assert_eq!(
                    selectors,
                    vec![RowSelector::skip(400_000), RowSelector::select(200_000)]
                );
            }
            other => panic!("expected selection, got {other:?}"),
        }
    }

    #[test]
    fn framing_rejects_bad_size_and_crc() {
        let deleted: RoaringTreemap = [1u64, 2].into_iter().collect();
        let blob = frame(&portable_bytes(&deleted));
        let err = unframe_dv_blob(&blob, 3).unwrap_err();
        assert!(format!("{err}").contains("size mismatch"));

        let mut corrupted = blob.clone();
        let mid = corrupted.len() / 2;
        corrupted[mid] ^= 0xFF;
        let err = unframe_dv_blob(&corrupted, blob.len() - 8).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("checksum") || msg.contains("size mismatch"),
            "unexpected: {msg}"
        );
    }

    #[test]
    fn cardinality_mismatch_is_rejected() {
        let deleted: RoaringTreemap = [1u64].into_iter().collect();
        let bytes = portable_bytes(&deleted);
        let decoded = deserialize_dv_bitmap(&bytes).unwrap();

        let err = validate_cardinality("f.parquet", 2, &decoded).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("cardinality"), "unexpected: {msg}");

        validate_cardinality("f.parquet", 1, &decoded).unwrap();
    }

    #[test]
    fn access_plan_scan_skip_and_selection() {
        // Three row groups of 10 rows: group 0 untouched, group 1 fully
        // deleted, group 2 rows 21..24 deleted (local 1..4).
        let deleted: RoaringTreemap = (10u64..20).chain(21u64..24).collect();
        let plan = full_file_access_plan(&[10, 10, 10], &deleted).unwrap();
        assert_eq!(&plan.inner()[0], &RowGroupAccess::Scan);
        assert_eq!(&plan.inner()[1], &RowGroupAccess::Skip);
        match &plan.inner()[2] {
            RowGroupAccess::Selection(sel) => {
                let selectors: Vec<RowSelector> = sel.clone().into();
                assert_eq!(
                    selectors,
                    vec![
                        RowSelector::select(1),
                        RowSelector::skip(3),
                        RowSelector::select(6)
                    ]
                );
            }
            other => panic!("expected selection, got {other:?}"),
        }
    }

    #[test]
    fn access_plan_rejects_out_of_range_rows() {
        let deleted: RoaringTreemap = [5u64, 25].into_iter().collect();
        let err = full_file_access_plan(&[10, 10], &deleted).unwrap_err();
        assert!(format!("{err}").contains("only has 20 rows"));
    }

    #[test]
    fn access_plan_rejects_negative_row_count_reported_by_a_corrupt_footer() {
        // A corrupt footer can report a negative row count for a row group. Round-trip through
        // the real parquet-crate RowGroupMetaData builder (`into_builder`, reusing a real row
        // group's own column metadata rather than a bare negative literal) to prove the guard
        // fires on the exact shape a corrupt footer would produce, not just an arbitrary i64.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("f.parquet");
        write_parquet(&path, 10);
        let metadata = read_metadata_with_page_index(&path);
        let corrupted = metadata
            .row_group(0)
            .clone()
            .into_builder()
            .set_num_rows(-5)
            .build()
            .unwrap();
        let row_counts = vec![corrupted.num_rows()];

        let deleted = RoaringTreemap::new();
        let err = full_file_access_plan(&row_counts, &deleted).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("-5"), "expected the negative value: {msg}");
        assert!(
            msg.contains("row group 0"),
            "expected the row group index: {msg}"
        );
    }

    #[test]
    fn access_plan_selects_complement_row_count() {
        // Random-ish pattern in one 100-row group: every 7th row deleted.
        let deleted: RoaringTreemap = (0u64..100).filter(|i| i % 7 == 0).collect();
        let plan = full_file_access_plan(&[100], &deleted).unwrap();
        match &plan.inner()[0] {
            RowGroupAccess::Selection(sel) => {
                let selected: usize = sel.iter().filter(|s| !s.skip).map(|s| s.row_count).sum();
                let skipped: usize = sel.iter().filter(|s| s.skip).map(|s| s.row_count).sum();
                assert_eq!(selected + skipped, 100);
                assert_eq!(skipped, deleted.len() as usize);
            }
            other => panic!("expected selection, got {other:?}"),
        }
    }

    #[test]
    fn split_access_plan_preserves_file_global_positions() {
        let metadata =
            metadata_with_page_offsets(&[3, 3, 3], &[(10, None), (20, None), (30, None)]);
        let plan = build_access_plan(
            &metadata,
            &RoaringTreemap::from_iter([1, 4, 7]),
            Some(&FileRange { start: 20, end: 21 }),
        )
        .unwrap();
        assert_eq!(plan.inner()[0], RowGroupAccess::Skip);
        assert_eq!(plan.inner()[2], RowGroupAccess::Skip);
        assert_eq!(
            plan.inner()[1],
            RowGroupAccess::Selection(RowSelection::from(vec![
                RowSelector::select(1),
                RowSelector::skip(1),
                RowSelector::select(1),
            ]))
        );
    }

    #[test]
    fn split_access_plan_uses_half_open_dictionary_page_boundaries() {
        let metadata =
            metadata_with_page_offsets(&[3, 3, 3], &[(20, Some(10)), (25, Some(20)), (30, None)]);
        let plan = build_access_plan(
            &metadata,
            &RoaringTreemap::from_iter([1]),
            Some(&FileRange { start: 20, end: 30 }),
        )
        .unwrap();
        assert_eq!(
            plan.inner(),
            &[
                RowGroupAccess::Skip,
                RowGroupAccess::Scan,
                RowGroupAccess::Skip
            ]
        );
    }

    #[test]
    fn split_access_plan_validates_excluded_rows_and_row_groups() {
        let metadata =
            metadata_with_page_offsets(&[3, 3, 3], &[(10, None), (20, None), (30, None)]);
        for range in [
            FileRange { start: 20, end: 21 },
            FileRange { start: 40, end: 50 },
        ] {
            let err =
                build_access_plan(&metadata, &RoaringTreemap::from_iter([1, 9]), Some(&range))
                    .unwrap_err();
            assert!(err.to_string().contains("only has 9 rows"));
        }
        // Metadata must be valid even when the split excludes the corrupt row group.
        let metadata = metadata_with_page_offsets(&[3, -1], &[(10, None), (20, None)]);
        assert!(build_access_plan(
            &metadata,
            &RoaringTreemap::new(),
            Some(&FileRange { start: 10, end: 11 }),
        )
        .is_err());
        let metadata = metadata_with_page_offsets(
            &[i64::MAX, i64::MAX, i64::MAX],
            &[(10, None), (20, None), (30, None)],
        );
        assert!(build_access_plan(
            &metadata,
            &RoaringTreemap::new(),
            Some(&FileRange { start: 10, end: 11 }),
        )
        .is_err());
    }

    #[test]
    fn split_access_plan_seeks_across_present_and_absent_roaring_containers() {
        for (first_group_rows, second_group_rows, marked_row) in [
            ((1_i64 << 32) + 3, 3, (1_u64 << 32) + 4),
            ((1_i64 << 32) + 100, 1_i64 << 32, (2_u64 << 32) + 50),
        ] {
            let metadata = metadata_with_page_offsets(
                &[first_group_rows, second_group_rows],
                &[(10, None), (20, None)],
            );
            let plan = build_access_plan(
                &metadata,
                &RoaringTreemap::from_iter([1, 2, marked_row]),
                Some(&FileRange { start: 20, end: 21 }),
            )
            .unwrap();
            assert_eq!(plan.inner()[0], RowGroupAccess::Skip);
            let RowGroupAccess::Selection(selection) = &plan.inner()[1] else {
                panic!("expected a selection in the second row group");
            };
            assert_eq!(selection.row_count(), second_group_rows as usize - 1);
            assert_eq!(selection.skipped_row_count(), 1);
        }

        // A corrupt position beyond an absent high-32-bit container remains an error.
        let metadata = metadata_with_page_offsets(&[(1_i64 << 32) + 100], &[(10, None)]);
        assert!(build_access_plan(
            &metadata,
            &RoaringTreemap::from_iter([1, (2_u64 << 32) + 50]),
            Some(&FileRange { start: 20, end: 21 }),
        )
        .is_err());
    }

    #[test]
    fn split_access_plan_has_no_selectors_for_excluded_groups() {
        let metadata = metadata_with_page_offsets(
            &[1_000, 1_000, 1_000],
            &[(10, None), (20, None), (30, None)],
        );
        let deleted = (0..1_000).chain(2_000..3_000).step_by(2).collect();
        let plan = build_access_plan(&metadata, &deleted, Some(&FileRange { start: 20, end: 21 }))
            .unwrap();
        assert_eq!(total_selectors(&plan), 0);
        assert_eq!(plan.inner()[1], RowGroupAccess::Scan);
        assert!(total_selectors(&build_access_plan(&metadata, &deleted, None).unwrap()) > 0);
    }

    /// The confirmed worst case: deleting every even row leaves
    /// no adjacent skips or selects to merge, so `build_access_plan` emits
    /// one non-coalescing `RowSelector` per row of the group.
    fn alternating_deleted(num_rows: u64) -> RoaringTreemap {
        (0..num_rows).step_by(2).collect()
    }

    #[test]
    fn total_selectors_counts_one_per_row_for_alternating_bitmap() {
        let deleted = alternating_deleted(1024);
        let plan = full_file_access_plan(&[1024], &deleted).unwrap();
        assert_eq!(total_selectors(&plan), 1024);
    }

    #[test]
    fn total_selectors_ignores_scan_and_skip_row_groups() {
        // Group 0 untouched (Scan), group 1 fully deleted (Skip): neither
        // carries a RowSelection, so both must contribute zero selectors.
        let deleted: RoaringTreemap = (10u64..20).collect();
        let plan = full_file_access_plan(&[10, 10], &deleted).unwrap();
        assert_eq!(total_selectors(&plan), 0);
    }

    /// Writes one file's on-disk parquet data for a full-file, alternating-bitmap deletion
    /// vector, returning its path, byte size, and deleted-row bitmap so callers needing the
    /// file's on-disk metadata (to size a memory pool exactly, or to replay the real reader
    /// path) can inspect it before building a [`DvScanFile`] from it.
    fn write_alternating_parquet(
        dir: &std::path::Path,
        num_rows: i64,
    ) -> (std::path::PathBuf, i64, RoaringTreemap) {
        let deleted = alternating_deleted(num_rows as u64);
        let path = dir.join("alternating.parquet");
        let size = write_parquet(&path, num_rows);
        (path, size, deleted)
    }

    /// Builds a [`DvScanFile`] with an inline deletion vector for an already-written parquet
    /// file at `path`.
    fn dv_scan_file_for_alternating(
        runtime_env: &Arc<RuntimeEnv>,
        path: &std::path::Path,
        size: i64,
        deleted: &RoaringTreemap,
    ) -> DvScanFile {
        let inline_data = portable_bytes(deleted);
        let file_path = format!("file://{}", path.display());
        let (data_store, _) = resolve_store(runtime_env, &file_path);
        DvScanFile {
            file: PartitionedFile::new(path.display().to_string(), size as u64),
            file_path,
            dv: Some(DeltaSparkDvDescriptor {
                storage_type: "i".to_string(),
                absolute_path: None,
                inline_data: Some(inline_data.clone()),
                offset: None,
                size_in_bytes: inline_data.len() as i32,
                cardinality: deleted.len() as i64,
            }),
            data_store,
            dv_store: None,
        }
    }

    #[tokio::test]
    async fn split_access_plan_reservation_tracks_only_retained_selectors() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("split.parquet");
        let size = write_parquet_with_properties(
            &path,
            3_000,
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(1_000))
                .build(),
        );
        let metadata = read_metadata_with_page_index(&path);
        let column = metadata.row_group(1).column(0);
        let offset = column
            .dictionary_page_offset()
            .unwrap_or_else(|| column.data_page_offset());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10_000_000));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .unwrap();
        let deleted = alternating_deleted(3_000);
        let full = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);
        let mut split = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);
        split.file.range = Some(FileRange {
            start: offset,
            end: offset + 1,
        });
        let files = attach_access_plans(runtime_env, &test_store_url(), vec![full, split])
            .await
            .unwrap();
        let full_plan = files[0].extensions.get::<ParquetAccessPlan>().unwrap();
        let split_plan = files[1].extensions.get::<ParquetAccessPlan>().unwrap();
        assert_eq!(total_selectors(full_plan), 3_000);
        assert_eq!(total_selectors(split_plan), 1_000);
        let full_reserved = files[0]
            .extensions
            .get::<DvAccessPlanReservation>()
            .unwrap()
            .0
            .size();
        let split_reserved = files[1]
            .extensions
            .get::<DvAccessPlanReservation>()
            .unwrap()
            .0
            .size();
        // Keep the existing reader-clone and page-index inflation allowance. Only the actual
        // DV selector count changes, not the proof or the whole-file admission bound.
        let page_bound = page_selection_bound_selectors(&metadata).unwrap();
        assert_eq!(
            split_reserved,
            reader_peak_bytes((1_000 + page_bound).min(3_000), 3).unwrap()
        );
        assert!(split_reserved < full_reserved);
        assert_eq!(pool.reserved(), full_reserved + split_reserved);
        drop(files);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn native_parquet_split_applies_global_deletions_with_and_without_pruning() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use datafusion::scalar::ScalarValue;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("split.parquet");
        let size = write_parquet_with_properties(
            &path,
            30,
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(10))
                .set_data_page_row_count_limit(2)
                .set_write_batch_size(2)
                .build(),
        );
        let metadata = read_metadata_with_page_index(&path);
        let column = metadata.row_group(1).column(0);
        let offset = column
            .dictionary_page_offset()
            .unwrap_or_else(|| column.data_page_offset());
        let deleted = RoaringTreemap::from_iter([1, 4, 11, 14, 17, 21]);
        for prune in [false, true] {
            let runtime_env = RuntimeEnvBuilder::new().build_arc().unwrap();
            let mut file = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);
            file.file.range = Some(FileRange {
                start: offset,
                end: offset + 1,
            });
            let files =
                attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![file])
                    .await
                    .unwrap();
            let session = Arc::new(SessionContext::new_with_config_rt(
                SessionConfig::new(),
                runtime_env,
            ));
            let (schema, _) = sequential_int64_batch(0);
            let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(15)))),
            ));
            let scan = crate::parquet::parquet_exec::init_datasource_exec(
                Arc::clone(&schema),
                Some(schema),
                None,
                ObjectStoreUrl::local_filesystem(),
                crate::parquet::parquet_support::ObjectStoreBackend::Local,
                vec![files],
                None,
                prune.then_some(vec![filter]),
                None,
                "UTC",
                true,
                false,
                false,
                false,
                &session,
                false,
                false,
                false,
                false,
                "",
                "",
            )
            .unwrap();
            let batches: Vec<_> = scan
                .execute(0, session.task_ctx())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let values: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            let expected: Vec<_> = (10..20)
                .filter(|id| !deleted.contains(*id as u64) && (!prune || *id >= 15))
                .collect();
            assert_eq!(values, expected, "pruning enabled: {prune}");
            if prune {
                let Some(datafusion::physical_plan::metrics::MetricValue::PruningMetrics {
                    pruning_metrics,
                    ..
                }) = scan
                    .metrics()
                    .unwrap()
                    .sum_by_name("page_index_rows_pruned")
                else {
                    panic!("expected page-index pruning metrics");
                };
                assert!(pruning_metrics.pruned() > 0);
            }
        }
    }

    /// Builds one file's [`DvScanFile`] carrying an inline, alternating-bitmap
    /// deletion vector over `num_rows` -- enough retained selectors to make
    /// the reservation's byte count non-trivial without needing an on-disk DV
    /// file. Used by the memory-accounting tests below.
    fn alternating_dv_scan_file(
        runtime_env: &Arc<RuntimeEnv>,
        dir: &std::path::Path,
        num_rows: i64,
    ) -> DvScanFile {
        let (path, size, deleted) = write_alternating_parquet(dir, num_rows);
        dv_scan_file_for_alternating(runtime_env, &path, size, &deleted)
    }

    /// A pool too small for even one `RowSelector` must reject the file's
    /// access plan with a clean, file-naming error instead of the caller
    /// materializing the selectors unbounded and risking an executor OOM.
    #[tokio::test]
    async fn attach_access_plans_rejects_oversized_dv_against_tiny_pool() {
        let tmp = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let scan_file = alternating_dv_scan_file(&runtime_env, tmp.path(), 1024);

        let err = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("alternating.parquet"),
            "error should name the file: {msg}"
        );
        assert!(
            msg.contains("Resources exhausted") || msg.contains("exceeding"),
            "error should surface pool exhaustion: {msg}"
        );
        assert!(
            msg.to_lowercase().contains("construct"),
            "a pool too small even for the construction-phase bound should fail with a \
             construction-phase message: {msg}"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "a rejected reservation must not leak bytes into the pool"
        );
    }

    /// A pool with room for the plan succeeds, reserves exactly the reader-lifecycle peak
    /// bound (`reader_peak_bytes`, never a hardcoded constant) once construction's transient
    /// peak has passed, attaches the reservation alongside the access plan, and releases it
    /// back to the pool when the returned files are dropped.
    #[tokio::test]
    async fn attach_access_plans_reserves_and_releases_selector_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1_000_000));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let scan_file = alternating_dv_scan_file(&runtime_env, tmp.path(), 1024);
        // A full-file alternating bitmap retains exactly one selector per row (1024), which
        // equals the file's total row count -- so the reader-peak clamp collapses to exactly
        // this file's retained selector count regardless of its real page-index bound.
        let expected_bytes = reader_peak_bytes(1024, 1).unwrap();

        let out = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(
            pool.reserved(),
            expected_bytes,
            "plan bytes should be reserved against the pool"
        );

        let reservation = out[0]
            .extensions
            .get::<DvAccessPlanReservation>()
            .expect("reservation extension should be attached alongside the access plan");
        assert_eq!(reservation.0.size(), expected_bytes);

        drop(out);
        assert_eq!(
            pool.reserved(),
            0,
            "dropping the files should release the reservation back to the pool"
        );
    }

    /// Multi-file variant of `attach_access_plans_reserves_and_releases_selector_bytes`: two
    /// files with distinct alternating deletion vectors (different row counts, so distinct
    /// selector byte counts) must have their reservations summed in the pool while the returned
    /// files are alive, and released in full once every returned file is dropped.
    #[tokio::test]
    async fn attach_access_plans_reserves_and_releases_selector_bytes_for_multiple_files() {
        let tmp_a = tempfile::tempdir().unwrap();
        let tmp_b = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10_000_000));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let scan_file_a = alternating_dv_scan_file(&runtime_env, tmp_a.path(), 1024);
        let scan_file_b = alternating_dv_scan_file(&runtime_env, tmp_b.path(), 512);
        // Per-file sum: each full-file alternating bitmap's reader-peak bound is independent of
        // the other file's row count (unlike a naive shared-factor formula would suggest).
        let expected_bytes =
            reader_peak_bytes(1024, 1).unwrap() + reader_peak_bytes(512, 1).unwrap();

        let out = attach_access_plans(
            Arc::clone(&runtime_env),
            &test_store_url(),
            vec![scan_file_a, scan_file_b],
        )
        .await
        .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(
            pool.reserved(),
            expected_bytes,
            "reserved bytes should be the SUM of both files' selector bytes while the files \
             are alive"
        );

        drop(out);
        assert_eq!(
            pool.reserved(),
            0,
            "dropping the files should release every file's reservation back to the pool"
        );
    }

    /// Counts the consumers registered with it, and every `register` call, so a test can pin
    /// how many consumers one `attach_access_plans` call adds to the task.
    #[derive(Debug, Default)]
    struct RegistrationCountingPool {
        state: std::sync::Mutex<RegistrationState>,
    }

    #[derive(Debug, Default)]
    struct RegistrationState {
        used: usize,
        registered: usize,
        register_calls: usize,
    }

    impl RegistrationCountingPool {
        /// Consumers registered right now (register calls minus unregister calls).
        fn registered(&self) -> usize {
            self.state.lock().unwrap().registered
        }

        /// Every `register` call ever made against this pool.
        fn register_calls(&self) -> usize {
            self.state.lock().unwrap().register_calls
        }
    }

    impl std::fmt::Display for RegistrationCountingPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let state = self.state.lock().unwrap();
            write!(
                f,
                "RegistrationCountingPool(used={}, registered={})",
                state.used, state.registered
            )
        }
    }

    impl MemoryPool for RegistrationCountingPool {
        fn name(&self) -> &str {
            "RegistrationCountingPool"
        }

        fn register(&self, _: &MemoryConsumer) {
            let mut state = self.state.lock().unwrap();
            state.registered += 1;
            state.register_calls += 1;
        }

        fn unregister(&self, _: &MemoryConsumer) {
            let mut state = self.state.lock().unwrap();
            state.registered = state
                .registered
                .checked_sub(1)
                .expect("unregister without a matching register");
        }

        fn grow(&self, _: &MemoryReservation, additional: usize) {
            self.state.lock().unwrap().used += additional;
        }

        fn shrink(&self, _: &MemoryReservation, subtractive: usize) {
            let mut state = self.state.lock().unwrap();
            state.used = state
                .used
                .checked_sub(subtractive)
                .expect("shrink below the bytes tracked by the pool");
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion::common::Result<()> {
            self.grow(reservation, additional);
            Ok(())
        }

        fn reserved(&self) -> usize {
            self.state.lock().unwrap().used
        }
    }

    /// One `attach_access_plans` call must add exactly one consumer to the task's pool no
    /// matter how many DV'd files it attaches, because the pool keeps an entry for each
    /// registered consumer, and a partition can have thousands of DV'd files. Each file's
    /// bytes must still return to the pool when that file alone drops, while the shared
    /// registration stays until the last file is gone, whatever other consumers the task
    /// registers meanwhile.
    #[tokio::test]
    async fn attach_access_plans_registers_one_consumer_per_call() {
        let tmp_a = tempfile::tempdir().unwrap();
        let tmp_b = tempfile::tempdir().unwrap();
        let tmp_c = tempfile::tempdir().unwrap();
        let counting_pool = Arc::new(RegistrationCountingPool::default());
        let pool: Arc<dyn MemoryPool> = Arc::clone(&counting_pool) as Arc<dyn MemoryPool>;
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let scan_file_a = alternating_dv_scan_file(&runtime_env, tmp_a.path(), 64);
        let scan_file_b = alternating_dv_scan_file(&runtime_env, tmp_b.path(), 128);
        let scan_file_c = alternating_dv_scan_file(&runtime_env, tmp_c.path(), 256);
        let bytes_a = reader_peak_bytes(64, 1).unwrap();
        let bytes_b = reader_peak_bytes(128, 1).unwrap();
        let bytes_c = reader_peak_bytes(256, 1).unwrap();

        let mut out = attach_access_plans(
            Arc::clone(&runtime_env),
            &test_store_url(),
            vec![scan_file_a, scan_file_b, scan_file_c],
        )
        .await
        .unwrap();
        assert_eq!(out.len(), 3);
        assert_eq!(
            counting_pool.register_calls(),
            1,
            "one attach_access_plans call should register exactly one consumer, not one per file"
        );
        assert_eq!(
            counting_pool.registered(),
            1,
            "the one registration should stay while the returned files are alive"
        );
        assert_eq!(pool.reserved(), bytes_a + bytes_b + bytes_c);

        // Another consumer of the same task, such as a hash join build.
        let build_bytes = 1000;
        let build = MemoryConsumer::new("HashJoinBuild").register(&pool);
        build.try_grow(build_bytes).unwrap();
        assert_eq!(counting_pool.registered(), 2);

        // Dropping one file returns only that file's bytes and keeps the shared registration.
        let last = out.pop().unwrap();
        drop(last);
        assert_eq!(pool.reserved(), bytes_a + bytes_b + build_bytes);
        assert_eq!(counting_pool.registered(), 2);

        drop(out);
        assert_eq!(pool.reserved(), build_bytes);
        assert_eq!(
            counting_pool.registered(),
            1,
            "the shared registration should go once the last file drops"
        );
        drop(build);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(counting_pool.registered(), 0);
    }

    /// A pool sized to fit only the larger of two files' selector bytes must reject the whole
    /// batch -- regardless of which file's reservation attempt happens to run first under
    /// `buffered`'s bounded concurrency -- and must not leave an earlier, transiently successful
    /// file's reservation stranded in the pool once the batch's error propagates: `try_collect`
    /// drops the whole in-flight `Vec<PartitionedFile>` (including any already-resolved file's
    /// attached `DvAccessPlanReservation`) as soon as any one file errors.
    #[tokio::test]
    async fn attach_access_plans_rejects_multi_file_batch_without_leaking_earlier_reservation() {
        let tmp_a = tempfile::tempdir().unwrap();
        let tmp_b = tempfile::tempdir().unwrap();

        // Write file A up front (rather than via `alternating_dv_scan_file`) so its on-disk
        // metadata -- and thus its exact page-selection bound -- is available here, before the
        // pool exists, to size `pool_capacity` using the exact same admission bound the
        // production code computes.
        let (path_a, size_a, deleted_a) = write_alternating_parquet(tmp_a.path(), 1024);
        let metadata_a = read_metadata_with_page_index(&path_a);
        let page_bound_a = page_selection_bound_selectors(&metadata_a).unwrap();

        // Sized to exactly fit the larger file's (1024 rows, cardinality 512) admission bound
        // alone -- derived, never hardcoded, so it tracks CONSTRUCTION_PEAK_FACTOR,
        // reader_peak_bytes, and size_of::<RowSelector>() across changes. Whichever of the two
        // files reserves first (the FIRST reservation each file makes) fits alone, but the
        // combined requirement (both files' admission bounds together) never does, so the
        // batch fails no matter the scheduling order under `buffered`'s bounded concurrency.
        let pool_capacity = admission_bound_bytes(512, 1, page_bound_a).unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_capacity));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let scan_file_a = dv_scan_file_for_alternating(&runtime_env, &path_a, size_a, &deleted_a);
        let scan_file_b = alternating_dv_scan_file(&runtime_env, tmp_b.path(), 512);

        let err = attach_access_plans(
            Arc::clone(&runtime_env),
            &test_store_url(),
            vec![scan_file_a, scan_file_b],
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Resources exhausted") || msg.contains("exceeding"),
            "error should surface pool exhaustion: {msg}"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "a rejected multi-file batch must not leak bytes from any file's reservation, \
             including one that transiently succeeded before the batch as a whole failed"
        );
    }

    /// A pool sized to fit only the STEADY-STATE reservation (`reader_peak_bytes` at this
    /// file's actual retained selector count) but not the larger admission bound must still be
    /// rejected: the pre-reserve step runs before `build_access_plan`, so undersizing only for
    /// steady state is not enough to admit a file whose transient admission-phase peak the pool
    /// cannot actually hold. The error must be textually distinguishable from a steady-state
    /// rejection (contains "construct").
    #[tokio::test]
    async fn construction_bound_rejects_before_building_the_plan() {
        let num_rows = 1024i64;
        let cardinality = 512i64; // alternating_deleted(1024).len()
        let num_row_groups = 1usize;

        let tmp = tempfile::tempdir().unwrap();
        let (path, size, deleted) = write_alternating_parquet(tmp.path(), num_rows);
        let metadata = read_metadata_with_page_index(&path);
        let page_bound = page_selection_bound_selectors(&metadata).unwrap();

        // A full-file alternating bitmap's actual retained selector count equals its total row
        // count, so its reader-peak-clamped steady state is exactly reader_peak_bytes(num_rows,
        // 1). This is strictly smaller than the admission bound below: S = 2 * cardinality +
        // num_row_groups (1025) is strictly larger than num_rows == R (1024) for this file
        // (S's one-selector row-group boundary padding), and the file's real page bound `P`
        // (from its default-written offset index, `page_bound` above) further inflates the
        // admission side via `S + P` -- so the true gap is
        // `reader_peak_bytes(S + page_bound, 1) - reader_peak_bytes(num_rows, 1) ==
        // 5 * (S + page_bound - num_rows) * size_of::<RowSelector>() ==
        // 5 * (1 + page_bound) * size_of::<RowSelector>()`, not merely the 1-selector S/R
        // difference alone. Deliberately near-tight, and NOT hardcoded to a specific byte
        // count: `page_bound` is measured from the real file, not assumed to be zero.
        let steady_state_bytes = reader_peak_bytes(num_rows as usize, num_row_groups).unwrap();
        let admission_bytes =
            admission_bound_bytes(cardinality, num_row_groups, page_bound).unwrap();
        assert!(
            steady_state_bytes < admission_bytes,
            "test setup invariant: steady state ({steady_state_bytes}) must be smaller than the \
             admission bound ({admission_bytes}) for this rejection to be meaningful"
        );

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(steady_state_bytes));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let scan_file = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);

        let err = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.to_lowercase().contains("construct"),
            "rejection at the pre-reserve step should carry a construction-phase message: {msg}"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "a rejected construction-phase reservation must not leak bytes into the pool"
        );
    }

    /// Directly verifies the reader-peak invariant end to end: after `attach_access_plans`
    /// completes, the attached reservation's steady-state size must equal `reader_peak_bytes`
    /// evaluated at this file's actual retained selector count and row-group count --
    /// computed independently here via `build_access_plan`/`total_selectors`, never hardcoded
    /// -- not the larger admission bound that was reserved up front.
    #[tokio::test]
    async fn steady_state_reservation_covers_reader_peak() {
        let tmp = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10_000_000));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let num_rows = 300i64;
        let deleted = alternating_deleted(num_rows as u64);
        let scan_file = alternating_dv_scan_file(&runtime_env, tmp.path(), num_rows);

        let out = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap();

        let plan = full_file_access_plan(&[num_rows], &deleted).unwrap();
        let expected_bytes = reader_peak_bytes(total_selectors(&plan), 1).unwrap();

        let reservation = out[0]
            .extensions
            .get::<DvAccessPlanReservation>()
            .expect("reservation extension should be attached alongside the access plan");
        assert_eq!(reservation.0.size(), expected_bytes);
        assert_eq!(pool.reserved(), expected_bytes);
    }

    #[test]
    fn admission_bound_bytes_derives_from_cardinality_and_row_groups() {
        let sel = size_of::<RowSelector>();

        // Zero cardinality, zero page bound: the reader term dominates in both cases below
        // (reader_peak_bytes(S, G) = (5S + 10G) * sel always exceeds CONSTRUCTION_PEAK_FACTOR
        // * S * sel = 3S * sel for S >= 1, since 5S alone already exceeds 3S).
        assert_eq!(
            admission_bound_bytes(0, 1, 0).unwrap(),
            (CONSTRUCTION_PEAK_FACTOR * sel).max(reader_peak_bytes(1, 1).unwrap())
        );
        // Many row groups, still zero cardinality.
        assert_eq!(
            admission_bound_bytes(0, 1_000, 0).unwrap(),
            (CONSTRUCTION_PEAK_FACTOR * 1_000 * sel).max(reader_peak_bytes(1_000, 1_000).unwrap())
        );
        // Typical case: cardinality dominates over a single row group, with a non-zero page
        // bound feeding only the reader-normalization term.
        let cardinality = 512usize;
        let num_row_groups = 1usize;
        let page_bound = 7usize;
        let s = 2 * cardinality + num_row_groups;
        assert_eq!(
            admission_bound_bytes(cardinality as i64, num_row_groups, page_bound).unwrap(),
            (CONSTRUCTION_PEAK_FACTOR * s * sel)
                .max(reader_peak_bytes(s + page_bound, num_row_groups).unwrap())
        );

        // Overflow anywhere in the derivation must produce a clean GeneralError, never a panic.
        let err = admission_bound_bytes(0, usize::MAX, 0).unwrap_err();
        assert!(matches!(err, GeneralError(_)), "unexpected error: {err:?}");
    }

    /// Checks the reservation against the combined selection that `reader_peak_bytes` charges
    /// for term 3: clones the attached plan as `create_initial_plan` does, builds the
    /// file-level selection with the deprecated `ParquetAccessPlan::into_overall_row_selection`,
    /// and recovers that `RowSelection`'s TRUE backing `Vec` capacity (not its length). The
    /// reader does not call `into_overall_row_selection`. Its copies of the selections are
    /// smaller (see `reader_peak_bytes`), so this checks the formula, not the reader's own
    /// allocations. #7766 tracks measuring the reader instead.
    ///
    /// This test (and `..._with_a_scan_row_group` below) covers the NO-page-index-pruning
    /// path only: neither ever calls `scan_selection` on the clone, so `retained_selectors`
    /// (from `total_selectors`, i.e. length, not capacity) is exact for BOTH the attached
    /// original and the clone here -- see `reader_path_peak_fits_the_reservation_with_page_pruning`
    /// for the case where the clone's own capacity can exceed its length. Also note the
    /// assertion below is purely arithmetic: `attached_plan`, `cloned_plan`, and `combined`
    /// are not necessarily all simultaneously resident in this process's memory at one program
    /// point (Rust may reuse `cloned_plan`'s allocation once `into_overall_row_selection`
    /// consumes it, before `combined` is bound) -- this test checks that the byte counts the
    /// real dependency reports add up within the reservation, not that three buffers are
    /// observed live at once via a profiler.
    #[tokio::test]
    async fn reader_path_peak_fits_the_reservation() {
        let tmp = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10_000_000));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let (path, size, deleted) = write_alternating_parquet(tmp.path(), 1024);
        let scan_file = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);

        let out = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap();
        let attached_plan = out[0]
            .extensions
            .get::<ParquetAccessPlan>()
            .expect("attach_access_plans should have attached a plan")
            .clone();
        let reservation = out[0]
            .extensions
            .get::<DvAccessPlanReservation>()
            .expect("reservation extension should be attached alongside the access plan");

        let retained_selectors = total_selectors(&attached_plan);

        // Mirror create_initial_plan's deep clone: the original (still reachable via
        // `out[0]`'s extensions) and the clone are live at once, exactly like the real reader.
        let cloned_plan = attached_plan.clone();
        let metadata = read_metadata_with_page_index(&path);
        // The combined selection that term 3 charges for. The reader does not build it.
        #[allow(deprecated)]
        let combined = cloned_plan
            .into_overall_row_selection(metadata.row_groups())
            .unwrap()
            .expect("a fully-alternating file should produce a combined RowSelection");
        // `From<RowSelection> for Vec<RowSelector>` moves the RowSelection's backing Vec, so
        // this preserves its TRUE allocated capacity -- not merely its length.
        let combined_selectors: Vec<RowSelector> = combined.into();
        let combined_capacity = combined_selectors.capacity();

        let peak_bytes = (retained_selectors + retained_selectors + combined_capacity)
            * size_of::<RowSelector>();
        assert!(
            peak_bytes <= reservation.0.size(),
            "the peak that reader_peak_bytes models ({peak_bytes} bytes: \
             {retained_selectors} retained selectors x 2 live plan copies + \
             {combined_capacity} combined-selection Vec capacity) must fit the reservation \
             ({} bytes)",
            reservation.0.size()
        );
    }

    /// Same check as `reader_path_peak_fits_the_reservation`, but with a two-row-group file
    /// where only the first group has any deletions -- the second stays `RowGroupAccess::Scan`
    /// (no `RowSelection`), exercising the combined selection's one-`select`-per-`Scan`-group
    /// term that a naive `k * total_selectors` bound would miss entirely. Like
    /// that test, this one never calls `scan_selection` on the clone, so it exercises the
    /// NO-page-index-pruning path only (clone length == clone capacity here); see the doc
    /// comment there for why `retained_selectors` is exact in this test and why the assertion
    /// below is arithmetic rather than a live-memory observation.
    #[tokio::test]
    async fn reader_path_peak_fits_the_reservation_with_a_scan_row_group() {
        let tmp = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10_000_000));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );

        // Two 500-row groups: only the first has any deletions, so the second stays a `Scan`
        // row group in the resulting ParquetAccessPlan.
        let rows_per_group = 500i64;
        let deleted: RoaringTreemap = alternating_deleted(rows_per_group as u64);
        let path = tmp.path().join("two_groups.parquet");
        let size = write_two_row_groups(&path, rows_per_group);
        let scan_file = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);

        let out = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap();
        let attached_plan = out[0]
            .extensions
            .get::<ParquetAccessPlan>()
            .expect("attach_access_plans should have attached a plan")
            .clone();
        assert_eq!(
            &attached_plan.inner()[1],
            &RowGroupAccess::Scan,
            "the second, untouched row group must stay Scan"
        );
        let reservation = out[0]
            .extensions
            .get::<DvAccessPlanReservation>()
            .expect("reservation extension should be attached alongside the access plan");

        let retained_selectors = total_selectors(&attached_plan);
        let cloned_plan = attached_plan.clone();
        let metadata = read_metadata_with_page_index(&path);
        // The combined selection that term 3 charges for. The reader does not build it.
        #[allow(deprecated)]
        let combined = cloned_plan
            .into_overall_row_selection(metadata.row_groups())
            .unwrap()
            .expect("a plan with a Selection row group should produce a combined RowSelection");
        let combined_selectors: Vec<RowSelector> = combined.into();
        let combined_capacity = combined_selectors.capacity();

        let peak_bytes = (retained_selectors + retained_selectors + combined_capacity)
            * size_of::<RowSelector>();
        assert!(
            peak_bytes <= reservation.0.size(),
            "the modelled peak with a Scan row group present ({peak_bytes} bytes) \
             must fit the reservation ({} bytes)",
            reservation.0.size()
        );
    }

    /// Checks the page-index-pruning case that drives the bound the highest: clones
    /// the attached plan (mirroring `create_initial_plan`), then intersects the clone's
    /// row-group `Selection` with a synthetic, all-selecting page `RowSelection` via
    /// `ParquetAccessPlan::scan_selection` -- the EXACT call `access_plan.rs`'s row-group
    /// intersection makes when `PagePruningAccessPlanFilter` fires
    /// (`existing_selection.intersection(&page_derived)` -> `RowSelection::intersection` ->
    /// `intersect_row_selections`, ANOTHER `from_fn` generator with `size_hint() == (0,
    /// None)`). The synthetic selection selects every row of the row group (a no-op filter --
    /// it changes nothing about which rows are scanned), included ONLY to drive the clone
    /// through the SAME capacity-inflating intersection path real page pruning takes, so the
    /// recovered capacity reflects the real dependency's growth strategy, not a model of it.
    /// `num_rows` is chosen just above a power of two (at test scale, `1,048,577` rows) so the
    /// intersection's `next_power_of_two` capacity jump is real and visible, not accidentally
    /// exact.
    ///
    /// Recovers BOTH the intersected clone's TRUE capacity and the subsequent combined
    /// selection's TRUE capacity (each via `into_inner()` / pattern-matching by value and
    /// `Into<Vec<RowSelector>>`, never `.clone()` -- cloning a `RowSelection` resets capacity
    /// to length, since `Vec::clone` allocates exactly `with_capacity(len)`), and asserts
    /// `attached_len + clone_capacity + combined_capacity` fits the reservation. Unlike
    /// `reader_path_peak_fits_the_reservation`, this test does NOT model the clone as exact --
    /// it is the one that would have caught the original under-count. As there, the combined
    /// selection is what term 3 charges for, not an allocation the reader makes (#7766).
    #[tokio::test]
    async fn reader_path_peak_fits_the_reservation_with_page_pruning() {
        let tmp = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100_000_000));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()
                .unwrap(),
        );
        let num_rows = 1025i64; // 2^10 + 1: next_power_of_two(1025) == 2048, a real jump.
        let (path, size, deleted) = write_alternating_parquet(tmp.path(), num_rows);
        let scan_file = dv_scan_file_for_alternating(&runtime_env, &path, size, &deleted);

        let out = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![scan_file])
            .await
            .unwrap();
        let attached_plan = out[0]
            .extensions
            .get::<ParquetAccessPlan>()
            .expect("attach_access_plans should have attached a plan")
            .clone();
        let reservation = out[0]
            .extensions
            .get::<DvAccessPlanReservation>()
            .expect("reservation extension should be attached alongside the access plan");
        let attached_len = total_selectors(&attached_plan);

        let all_select = RowSelection::from(vec![RowSelector::select(num_rows as usize)]);

        // Mirror create_initial_plan's clone, then simulate PagePruningAccessPlanFilter firing
        // against it.
        let mut clone_for_capacity = attached_plan.clone();
        clone_for_capacity.scan_selection(0, all_select.clone());
        // Recover the intersected clone's TRUE capacity: `into_inner()` moves the
        // `Vec<RowGroupAccess>` out without cloning, and pattern-matching by value on the
        // result moves the `RowSelection` out the same way -- neither step clones it.
        let clone_selection = match clone_for_capacity.into_inner().into_iter().next().unwrap() {
            RowGroupAccess::Selection(sel) => sel,
            other => panic!(
                "expected row group 0 to carry a Selection after scan_selection, got {other:?}"
            ),
        };
        let clone_selectors: Vec<RowSelector> = clone_selection.into();
        let clone_capacity = clone_selectors.capacity();
        assert!(
            clone_capacity > attached_len,
            "test setup invariant: the intersection must actually inflate the clone's capacity \
             past its length ({attached_len}) for this test to exercise the fix -- got \
             {clone_capacity}"
        );

        // A second, independently-reconstructed intersected clone (identical content, so the
        // SAME deterministic capacity) feeds into_overall_row_selection, built from the plan
        // AFTER page pruning has mutated it, as term 3 assumes.
        let mut clone_for_combining = attached_plan.clone();
        clone_for_combining.scan_selection(0, all_select);
        let metadata = read_metadata_with_page_index(&path);
        #[allow(deprecated)]
        let combined = clone_for_combining
            .into_overall_row_selection(metadata.row_groups())
            .unwrap()
            .expect("a plan with a Selection row group should produce a combined RowSelection");
        let combined_selectors: Vec<RowSelector> = combined.into();
        let combined_capacity = combined_selectors.capacity();

        let peak_bytes =
            (attached_len + clone_capacity + combined_capacity) * size_of::<RowSelector>();
        assert!(
            peak_bytes <= reservation.0.size(),
            "the modelled peak WITH page-index pruning firing against the clone \
             ({peak_bytes} bytes: {attached_len} attached selectors + {clone_capacity} \
             intersected-clone Vec capacity + {combined_capacity} combined-selection Vec \
             capacity) must fit the reservation ({} bytes)",
            reservation.0.size()
        );
    }

    /// Property check over a grid of `(cardinality, num_row_groups, page_bound)` combinations,
    /// each checked at several `R <= S`: the reader-lifecycle steady-state bound can never
    /// exceed the admission bound reserved up front -- the resize at the end of
    /// `attach_access_plan` must never need to GROW the reservation, only shrink it.
    #[test]
    fn resize_never_grows() {
        for cardinality in [0i64, 1, 5, 100, 1_000, 10_000] {
            for num_row_groups in [1usize, 2, 5, 100] {
                for page_bound in [0usize, 1, 3, 50] {
                    let s = 2 * cardinality as usize + num_row_groups;
                    let admission =
                        admission_bound_bytes(cardinality, num_row_groups, page_bound).unwrap();
                    // Sample the real invariant `R <= S` at both extremes and the midpoint --
                    // reader_peak_bytes is monotone in its first argument, so checking a few
                    // representative points is sufficient to catch a regression.
                    for &r in &[0usize, s / 2, s] {
                        let rp_bound = r + page_bound;
                        let reader_bytes = reader_peak_bytes(rp_bound, num_row_groups).unwrap();
                        assert!(
                            reader_bytes <= admission,
                            "reader_peak_bytes({rp_bound}, {num_row_groups}) = {reader_bytes} \
                             must not exceed admission_bound_bytes({cardinality}, \
                             {num_row_groups}, {page_bound}) = {admission} for R={r} <= S={s}"
                        );
                    }
                }
            }
        }
    }

    /// `page_selection_bound_selectors` must return exactly `0` when the file's metadata
    /// carries no offset index (the `unwrap_or(0)` this module's doc comment claims is
    /// provably safe, not merely a convenient default), and the shared
    /// `PageIndexPolicy::Optional` fetch used throughout this module must actually populate the
    /// offset index when the file has one -- otherwise every other test in this file exercising
    /// `page_selection_bound_selectors` indirectly would be silently testing against `0`
    /// instead of a real page-index bound.
    #[test]
    fn page_selection_bound_selectors_reflects_offset_index_presence() {
        let tmp = tempfile::tempdir().unwrap();

        // A file written with the offset index explicitly disabled: no page locations to bound.
        let no_index_path = tmp.path().join("no_page_index.parquet");
        write_parquet_with_properties(
            &no_index_path,
            1024,
            WriterProperties::builder()
                .set_offset_index_disabled(true)
                .build(),
        );
        let metadata_without_index = read_metadata_with_page_index(&no_index_path);
        assert!(
            !metadata_without_index
                .page_index()
                .is_some_and(|page_index| page_index.has_offset_indexes()),
            "test setup invariant: this file must have no offset index"
        );
        assert_eq!(
            page_selection_bound_selectors(&metadata_without_index).unwrap(),
            0
        );

        // A file written with default properties: the offset index is written by default, and
        // the PageIndexPolicy::Optional fetch this module uses must actually populate it.
        let indexed_path = tmp.path().join("with_page_index.parquet");
        write_parquet(&indexed_path, 1024);
        let metadata_with_index = read_metadata_with_page_index(&indexed_path);
        assert!(
            metadata_with_index
                .page_index()
                .is_some_and(|page_index| page_index.has_offset_indexes()),
            "a default-written file should carry an offset index -- if this fails, the \
             Optional page-index fetch policy stopped populating it, and \
             page_selection_bound_selectors would be silently under-bounding"
        );
        assert!(
            page_selection_bound_selectors(&metadata_with_index).unwrap() > 0,
            "a file with pages and an offset index should have a positive page-selection bound"
        );
    }

    // -----------------------------------------------------------------------------------------
    // Malformed-input hardening matrix: every way a deletion-vector blob can be corrupted
    // (truncation, CRC, magic, length lies, cardinality lies, and general bit-flip fuzzing) must
    // yield a clean `Err`, NEVER a panic and never a silently wrong answer.
    // -----------------------------------------------------------------------------------------

    /// Runs `f` under `catch_unwind`, failing the test with `context` if it panics. Every
    /// malformed-input case below routes through this so a panic surfaces as an attributable test
    /// failure instead of aborting the whole test binary silently at whichever case triggered it.
    fn assert_no_panic<T>(context: &str, f: impl FnOnce() -> T + std::panic::UnwindSafe) -> T {
        match std::panic::catch_unwind(f) {
            Ok(result) => result,
            Err(_) => panic!("panicked while decoding malformed input: {context}"),
        }
    }

    /// A valid on-disk-framed blob (`[i32 BE size][data][i32 BE crc]`) plus its unframed `data`
    /// payload (the portable-format `[i32 LE magic][RoaringTreemap bytes]`, the same bytes an
    /// inline DV descriptor would carry directly), shared by every malformed-input case below so
    /// each corruption starts from one known-good baseline.
    fn valid_dv_fixture() -> (Vec<u8>, Vec<u8>) {
        let deleted: RoaringTreemap = [1u64, 5, 6, 7, 1000, (3u64 << 32) + 42]
            .into_iter()
            .collect();
        let data = portable_bytes(&deleted);
        let blob = frame(&data);
        (blob, data)
    }

    /// An inline payload whose length disagrees with the descriptor's size must be rejected
    /// before decoding; the JVM did the z85 decode, so this is native's only check point.
    #[test]
    fn inline_payload_length_must_match_descriptor_size() {
        let (_blob, data) = valid_dv_fixture();
        let err =
            check_inline_payload_size("part-0.parquet", &data, data.len() as i32 + 1).unwrap_err();
        let message = format!("{err}");
        assert!(
            message.contains(&format!("{}", data.len()))
                && message.contains(&format!("{}", data.len() + 1)),
            "expected both lengths in: {message}"
        );
        assert!(check_inline_payload_size("part-0.parquet", &data, data.len() as i32).is_ok());
    }

    /// Row counts that overflow when summed come from a corrupt footer; the sweep must fail
    /// with the checked error rather than wrap and misfire the total-rows check.
    #[test]
    fn access_plan_rejects_row_counts_that_overflow_when_summed() {
        let deleted: RoaringTreemap = [1u64].into_iter().collect();
        let err = full_file_access_plan(&[i64::MAX, i64::MAX, i64::MAX], &deleted).unwrap_err();
        assert!(
            format!("{err}").contains("overflow"),
            "expected an overflow error, got: {err}"
        );
    }

    /// Deleting the last row of one group and the first row of the next lands one skip at
    /// the tail of group k and one at the head of group k+1, with no selector crossing the
    /// boundary.
    #[test]
    fn access_plan_handles_deleted_rows_on_a_row_group_boundary() {
        let deleted: RoaringTreemap = [9u64, 10].into_iter().collect();
        let plan = full_file_access_plan(&[10, 10, 10], &deleted).unwrap();
        match &plan.inner()[0] {
            RowGroupAccess::Selection(sel) => {
                let selectors: Vec<RowSelector> = sel.clone().into();
                assert_eq!(
                    selectors,
                    vec![RowSelector::select(9), RowSelector::skip(1)]
                );
            }
            other => panic!("expected selection in group 0, got {other:?}"),
        }
        match &plan.inner()[1] {
            RowGroupAccess::Selection(sel) => {
                let selectors: Vec<RowSelector> = sel.clone().into();
                assert_eq!(
                    selectors,
                    vec![RowSelector::skip(1), RowSelector::select(9)]
                );
            }
            other => panic!("expected selection in group 1, got {other:?}"),
        }
        assert_eq!(&plan.inner()[2], &RowGroupAccess::Scan);
    }

    /// (1) Truncating a valid on-disk-framed blob at EVERY byte length from 0 to `len - 1` must
    /// be rejected cleanly by `unframe_dv_blob`, never panic -- covers every truncation point in
    /// one deterministic sweep rather than a few hand-picked lengths.
    #[test]
    fn unframe_rejects_every_truncation_length() {
        let (blob, data) = valid_dv_fixture();
        let expected_size = data.len();
        for len in 0..blob.len() {
            let truncated = &blob[..len];
            let result = assert_no_panic(&format!("on-disk blob truncated to {len} bytes"), || {
                unframe_dv_blob(truncated, expected_size)
            });
            assert!(
                result.is_err(),
                "truncating the on-disk blob to {len}/{} bytes should be rejected",
                blob.len()
            );
        }
    }

    /// (1, inline-DV path) `attach_access_plan` feeds an inline descriptor's `inline_data`
    /// straight to `deserialize_dv_bitmap`, skipping `unframe_dv_blob` entirely -- it carries no
    /// `[size][data][crc]` framing, just `[i32 LE magic]...`. Every truncation length of that
    /// unframed payload must also be handled cleanly: either a clean `Err`, or -- if a truncated
    /// prefix happens to still parse -- a well-formed treemap that `build_access_plan` can
    /// consume without panicking. Never a panic in either step.
    #[test]
    fn deserialize_rejects_every_truncation_length_of_inline_payload() {
        let (_blob, data) = valid_dv_fixture();
        for len in 0..data.len() {
            let truncated = &data[..len];
            let context = format!("inline payload truncated to {len} bytes");
            let result = assert_no_panic(&context, || deserialize_dv_bitmap(truncated));
            if let Ok(treemap) = result {
                let max_row = treemap
                    .max()
                    .and_then(|m| m.checked_add(1))
                    .unwrap_or(u64::MAX);
                assert_no_panic(&format!("{context}: build_access_plan on survivor"), || {
                    let _ = full_file_access_plan(&[max_row as i64], &treemap);
                });
            }
        }
    }

    /// (2) Flipping each byte of the CRC field individually must be rejected as a checksum
    /// mismatch. XORing with `0xFF` guarantees the flipped byte differs from its original value
    /// at that position, so every flip actually corrupts the checksum -- it can never coincide
    /// with the real value by construction.
    #[test]
    fn unframe_rejects_every_crc_byte_flip() {
        let (blob, data) = valid_dv_fixture();
        let expected_size = data.len();
        let crc_start = blob.len() - 4;
        for i in crc_start..blob.len() {
            let mut corrupted = blob.clone();
            corrupted[i] ^= 0xFF;
            let context = format!("CRC byte {i} flipped");
            let result = assert_no_panic(&context, || unframe_dv_blob(&corrupted, expected_size));
            let err = result.unwrap_err();
            assert!(
                format!("{err}").contains("checksum"),
                "{context} should be reported as a checksum mismatch: {err}"
            );
        }
    }

    /// (3) A magic number that matches neither known format must be rejected by name -- checked
    /// against both obviously-wrong values and the bitwise complement of each real magic (which,
    /// by construction, can never accidentally equal either real magic).
    #[test]
    fn deserialize_rejects_corrupted_magic() {
        let (_blob, data) = valid_dv_fixture();
        let payload = &data[4..]; // magic-stripped body, reused under every corrupted magic
        for bad_magic in [0i32, 1, -1, i32::MAX, !PORTABLE_MAGIC, !NATIVE_MAGIC] {
            assert_ne!(bad_magic, PORTABLE_MAGIC);
            assert_ne!(bad_magic, NATIVE_MAGIC);
            let mut corrupted = bad_magic.to_le_bytes().to_vec();
            corrupted.extend_from_slice(payload);
            let context = format!("magic corrupted to {bad_magic}");
            let result = assert_no_panic(&context, || deserialize_dv_bitmap(&corrupted));
            let err = result.unwrap_err();
            assert!(
                format!("{err}").contains("magic"),
                "{context}: unexpected error: {err}"
            );
        }
    }

    /// (4a) A declared size larger than the buffer actually holds must be rejected as truncated
    /// -- not read out of bounds, not panic -- even when the descriptor's `expected_size` agrees
    /// with the (lied-about) declared size, so it is the truncation check, not the size-mismatch
    /// check, that has to catch it.
    #[test]
    fn unframe_rejects_size_field_larger_than_buffer() {
        let (_blob, data) = valid_dv_fixture();
        let lie = data.len() + 1_000_000; // declares far more data than the buffer holds
        let mut lied_blob = (lie as i32).to_be_bytes().to_vec();
        lied_blob.extend_from_slice(&data);
        lied_blob.extend((crc32fast::hash(&data) as i32).to_be_bytes());
        let result = assert_no_panic("size field lies larger than the buffer", || {
            unframe_dv_blob(&lied_blob, lie)
        });
        let err = result.unwrap_err();
        assert!(
            format!("{err}").contains("truncated"),
            "unexpected error: {err}"
        );
    }

    /// (4b) A declared size smaller than the data actually written shifts which bytes get hashed
    /// as the CRC input, so it must surface as a checksum mismatch -- never a panic, never a
    /// successful decode of a differently-sliced payload.
    #[test]
    fn unframe_rejects_size_field_smaller_than_actual_data() {
        let (_blob, data) = valid_dv_fixture();
        let lie = data.len() - 4; // declares less data than was actually written
        let mut lied_blob = (lie as i32).to_be_bytes().to_vec();
        lied_blob.extend_from_slice(&data);
        lied_blob.extend((crc32fast::hash(&data) as i32).to_be_bytes());
        let result = assert_no_panic("size field lies smaller than actual data", || {
            unframe_dv_blob(&lied_blob, lie)
        });
        let err = result.unwrap_err();
        assert!(
            format!("{err}").contains("checksum"),
            "unexpected error: {err}"
        );
    }

    /// (5) `validate_cardinality` must reject absurd cardinality claims in BOTH directions -- far
    /// too high (a stale descriptor claiming millions of deletions for a handful of actual bits)
    /// and far too low (zero or negative expected against many actual bits) -- and must never
    /// panic, including when a negative `expected` (an `i64`) is cast to the `u64` comparison
    /// `deleted.len()` uses.
    #[test]
    fn validate_cardinality_rejects_absurd_mismatches_in_both_directions() {
        let deleted: RoaringTreemap = (0u64..1000).collect(); // 1000 actual deletions

        for (context, expected) in [
            ("claimed far too high", i64::MAX),
            ("claimed far too low (zero)", 0i64),
            ("claimed negative", -1i64),
        ] {
            let result = assert_no_panic(context, || {
                validate_cardinality("f.parquet", expected, &deleted)
            });
            let err = result.unwrap_err();
            assert!(
                format!("{err}").contains("cardinality"),
                "{context}: unexpected error: {err}"
            );
        }

        // Reverse imbalance: an empty bitmap against a huge claimed cardinality.
        let empty = RoaringTreemap::new();
        let result = assert_no_panic("empty bitmap vs huge claimed cardinality", || {
            validate_cardinality("f.parquet", 1_000_000_000, &empty)
        });
        let err = result.unwrap_err();
        assert!(
            format!("{err}").contains("cardinality"),
            "unexpected error: {err}"
        );
    }

    /// (6) Single-bit-flip fuzz sweep over one valid on-disk-framed blob: for every bit position,
    /// flip it and run the FULL decode pipeline (`unframe_dv_blob` then `deserialize_dv_bitmap`).
    /// Every outcome must be either a clean `Err` or a successfully-decoded, well-formed treemap
    /// that `build_access_plan` can consume without panicking -- NEVER a panic in either step.
    /// Bounded to one pass over one blob's bits, so runtime stays well under 5s.
    #[test]
    fn single_bit_flip_sweep_never_panics() {
        let (blob, data) = valid_dv_fixture();
        let expected_size = data.len();
        let mut checked = 0usize;

        for byte_idx in 0..blob.len() {
            for bit in 0u8..8 {
                let mut corrupted = blob.clone();
                corrupted[byte_idx] ^= 1 << bit;
                let context = format!("byte {byte_idx} bit {bit} flipped");
                checked += 1;

                let unframed = assert_no_panic(&context, || {
                    unframe_dv_blob(&corrupted, expected_size).map(|d| d.to_vec())
                });
                let Ok(unframed_data) = unframed else {
                    continue;
                };

                let decoded = assert_no_panic(&context, || deserialize_dv_bitmap(&unframed_data));
                if let Ok(treemap) = decoded {
                    // A "VALID selection": consuming the decoded treemap downstream must not
                    // panic either, whatever its contents happen to be. `checked_add` avoids an
                    // overflow panic (rather than a clean Err) if corruption produced a max value
                    // of u64::MAX.
                    let max_row = treemap
                        .max()
                        .and_then(|m| m.checked_add(1))
                        .unwrap_or(u64::MAX);
                    assert_no_panic(&format!("{context}: build_access_plan"), || {
                        let _ = full_file_access_plan(&[max_row as i64], &treemap);
                    });
                }
            }
        }
        assert_eq!(
            checked,
            blob.len() * 8,
            "every single-bit flip must have been exercised"
        );
    }

    /// (6, inline-DV path) Same single-bit-flip sweep as above, but over the shorter, unframed
    /// inline payload (`deserialize_dv_bitmap` only, no `unframe_dv_blob`) -- the exact bytes an
    /// inline `DeltaSparkDvDescriptor.inline_data` carries. Bounded to one pass over one
    /// (shorter) payload's bits.
    #[test]
    fn inline_payload_single_bit_flip_sweep_never_panics() {
        let (_blob, data) = valid_dv_fixture();
        let mut checked = 0usize;

        for byte_idx in 0..data.len() {
            for bit in 0u8..8 {
                let mut corrupted = data.clone();
                corrupted[byte_idx] ^= 1 << bit;
                let context = format!("inline byte {byte_idx} bit {bit} flipped");
                checked += 1;

                let decoded = assert_no_panic(&context, || deserialize_dv_bitmap(&corrupted));
                if let Ok(treemap) = decoded {
                    let max_row = treemap
                        .max()
                        .and_then(|m| m.checked_add(1))
                        .unwrap_or(u64::MAX);
                    assert_no_panic(&format!("{context}: build_access_plan"), || {
                        let _ = full_file_access_plan(&[max_row as i64], &treemap);
                    });
                }
            }
        }
        assert_eq!(
            checked,
            data.len() * 8,
            "every single-bit flip of the inline payload must have been exercised"
        );
    }

    /// An `InMemory` store that counts the reads of each path. Reads of the path set by
    /// `with_gate` wait until `release` is called.
    #[derive(Debug)]
    struct TestStore {
        inner: object_store::memory::InMemory,
        reads: std::sync::Mutex<std::collections::HashMap<Path, usize>>,
        gated: Option<Path>,
        gate: tokio::sync::watch::Sender<bool>,
    }

    impl TestStore {
        fn new() -> Self {
            Self {
                inner: object_store::memory::InMemory::new(),
                reads: std::sync::Mutex::new(std::collections::HashMap::new()),
                gated: None,
                gate: tokio::sync::watch::channel(false).0,
            }
        }

        fn with_gate(mut self, gated: &str) -> Self {
            self.gated = Some(Path::from(gated));
            self
        }

        fn release(&self) {
            self.gate.send_replace(true);
        }

        /// Reads of `location` issued so far, including held ones.
        fn reads(&self, location: &str) -> usize {
            let location = Path::from(location);
            self.reads
                .lock()
                .unwrap()
                .get(&location)
                .copied()
                .unwrap_or(0)
        }

        async fn put_bytes(&self, location: &str, bytes: Vec<u8>) {
            self.inner
                .put(&Path::from(location), bytes::Bytes::from(bytes).into())
                .await
                .unwrap();
        }

        async fn before_read(&self, location: &Path) {
            *self
                .reads
                .lock()
                .unwrap()
                .entry(location.clone())
                .or_default() += 1;
            if self.gated.as_ref() == Some(location) {
                let mut gate = self.gate.subscribe();
                gate.wait_for(|released| *released).await.unwrap();
            }
        }
    }

    impl std::fmt::Display for TestStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "test-store")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for TestStore {
        async fn put_opts(
            &self,
            p: &Path,
            v: object_store::PutPayload,
            o: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(p, v, o).await
        }

        async fn put_multipart_opts(
            &self,
            p: &Path,
            o: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(p, o).await
        }

        async fn get_opts(
            &self,
            p: &Path,
            o: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.before_read(p).await;
            self.inner.get_opts(p, o).await
        }

        async fn get_ranges(
            &self,
            p: &Path,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.before_read(p).await;
            self.inner.get_ranges(p, ranges).await
        }

        fn delete_stream(
            &self,
            paths: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(paths)
        }

        fn list(
            &self,
            p: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }

        async fn list_with_delimiter(
            &self,
            p: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    const DATA_PATH: &str = "data.parquet";
    const DV_PATH: &str = "dv.bin";
    const OVERLAP_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

    /// Parquet bytes for rows `0..num_rows` in row groups of `rows_per_group`.
    fn parquet_bytes(num_rows: i64, rows_per_group: usize) -> Vec<u8> {
        let (schema, batch) = sequential_int64_batch(num_rows);
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    /// A DV file body: one version byte, then `framed` at offset 1.
    fn dv_file_bytes(framed: &[u8]) -> Vec<u8> {
        let mut bytes = vec![1u8];
        bytes.extend_from_slice(framed);
        bytes
    }

    /// A scan file whose data file and on-disk DV (at offset 1) both live in `store`.
    fn on_disk_scan_file(
        store: &Arc<TestStore>,
        data_path: &str,
        data_size: u64,
        dv_path: &str,
        deleted: &RoaringTreemap,
    ) -> DvScanFile {
        let store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
        DvScanFile {
            file: PartitionedFile::new(data_path, data_size),
            file_path: format!("memory:///{data_path}"),
            dv: Some(DeltaSparkDvDescriptor {
                storage_type: "p".to_string(),
                absolute_path: Some(format!("memory:///{dv_path}")),
                inline_data: None,
                offset: Some(1),
                size_in_bytes: portable_bytes(deleted).len() as i32,
                cardinality: deleted.len() as i64,
            }),
            data_store: Arc::clone(&store),
            dv_store: Some((store, Path::from(dv_path))),
        }
    }

    /// Stages a 10-row data file and an on-disk DV whose framed blob is `framed`, and returns
    /// the scan file for them.
    async fn stage_small_on_disk_file(
        store: &Arc<TestStore>,
        deleted: &RoaringTreemap,
        framed: Vec<u8>,
    ) -> DvScanFile {
        let parquet = parquet_bytes(10, 10);
        let size = parquet.len() as u64;
        store.put_bytes(DATA_PATH, parquet).await;
        store.put_bytes(DV_PATH, dv_file_bytes(&framed)).await;
        on_disk_scan_file(store, DATA_PATH, size, DV_PATH, deleted)
    }

    fn rows_1_and_3_deleted() -> RoaringTreemap {
        [1u64, 3].into_iter().collect()
    }

    /// The single row group's selectors for [`rows_1_and_3_deleted`] over 10 rows.
    fn assert_rows_1_and_3_skipped(file: &PartitionedFile) {
        let plan = file
            .extensions
            .get::<ParquetAccessPlan>()
            .expect("the file should carry an access plan");
        match &plan.inner()[0] {
            RowGroupAccess::Selection(sel) => {
                let selectors: Vec<RowSelector> = sel.clone().into();
                assert_eq!(
                    selectors,
                    vec![
                        RowSelector::select(1),
                        RowSelector::skip(1),
                        RowSelector::select(1),
                        RowSelector::skip(1),
                        RowSelector::select(6),
                    ]
                );
            }
            other => panic!("expected a selection, got {other:?}"),
        }
    }

    /// Waits until `store` has seen a read of `path`, panicking after [`OVERLAP_WAIT`].
    async fn wait_for_read(store: &TestStore, path: &str) {
        tokio::time::timeout(OVERLAP_WAIT, async {
            while store.reads(path) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no read of {path} was issued within {OVERLAP_WAIT:?}"));
    }

    /// Holds the DV blob read and drives `attach_access_plans` until the data file's footer
    /// read is issued: the footer must not wait for the DV.
    #[tokio::test]
    async fn footer_read_is_issued_while_the_dv_read_is_held() {
        let store = Arc::new(TestStore::new().with_gate(DV_PATH));
        let deleted = rows_1_and_3_deleted();
        let file =
            stage_small_on_disk_file(&store, &deleted, frame(&portable_bytes(&deleted))).await;
        let runtime_env = Arc::new(RuntimeEnv::default());
        let store_url = test_store_url();

        let attach = attach_access_plans(Arc::clone(&runtime_env), &store_url, vec![file]);
        tokio::pin!(attach);
        tokio::select! {
            res = &mut attach => panic!("finished while the DV read was held: {:?}", res.err()),
            _ = wait_for_read(&store, DATA_PATH) => {}
        }
        assert_eq!(
            store.reads(DV_PATH),
            1,
            "the DV read should be the one held"
        );
        store.release();

        let out = attach.await.unwrap();
        assert_eq!(out.len(), 1);
        assert_rows_1_and_3_skipped(&out[0]);
    }

    /// Mirror of `footer_read_is_issued_while_the_dv_read_is_held`: holds the footer read and
    /// expects the DV read to be issued.
    #[tokio::test]
    async fn dv_read_is_issued_while_the_footer_read_is_held() {
        let store = Arc::new(TestStore::new().with_gate(DATA_PATH));
        let deleted = rows_1_and_3_deleted();
        let file =
            stage_small_on_disk_file(&store, &deleted, frame(&portable_bytes(&deleted))).await;
        let runtime_env = Arc::new(RuntimeEnv::default());
        let store_url = test_store_url();

        let attach = attach_access_plans(Arc::clone(&runtime_env), &store_url, vec![file]);
        tokio::pin!(attach);
        tokio::select! {
            res = &mut attach => panic!("finished while the footer read was held: {:?}", res.err()),
            _ = wait_for_read(&store, DV_PATH) => {}
        }
        assert!(
            store.reads(DATA_PATH) > 0,
            "the footer read should be the one held"
        );
        store.release();

        let out = attach.await.unwrap();
        assert_eq!(out.len(), 1);
        assert_rows_1_and_3_skipped(&out[0]);
    }

    fn runtime_env_with_pool(pool: &Arc<dyn MemoryPool>) -> Arc<RuntimeEnv> {
        Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(pool))
                .build()
                .unwrap(),
        )
    }

    /// A bad CRC fails the file while its footer read is still held, and reserves nothing.
    #[tokio::test]
    async fn corrupt_dv_fails_without_waiting_for_a_slow_footer() {
        let store = Arc::new(TestStore::new().with_gate(DATA_PATH));
        let deleted = rows_1_and_3_deleted();
        let mut framed = frame(&portable_bytes(&deleted));
        let last = framed.len() - 1;
        framed[last] ^= 0xff;
        let file = stage_small_on_disk_file(&store, &deleted, framed).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let runtime_env = runtime_env_with_pool(&pool);

        let err = tokio::time::timeout(
            OVERLAP_WAIT,
            attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![file]),
        )
        .await
        .expect("a corrupt DV should fail without waiting for the held footer read")
        .unwrap_err();
        store.release();

        let msg = err.to_string();
        assert!(msg.contains("checksum mismatch"), "{msg}");
        assert_eq!(pool.reserved(), 0);
    }

    /// A valid DV next to a missing data file reports the footer error and reserves nothing.
    #[tokio::test]
    async fn missing_data_file_reports_the_footer_error() {
        let store = Arc::new(TestStore::new());
        let deleted = rows_1_and_3_deleted();
        store
            .put_bytes(DV_PATH, dv_file_bytes(&frame(&portable_bytes(&deleted))))
            .await;
        let file = on_disk_scan_file(&store, DATA_PATH, 1024, DV_PATH, &deleted);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let runtime_env = runtime_env_with_pool(&pool);

        let err = attach_access_plans(Arc::clone(&runtime_env), &test_store_url(), vec![file])
            .await
            .unwrap_err();

        let msg = err.to_string();
        assert!(
            msg.contains("Failed to read parquet footer of memory:///data.parquet"),
            "{msg}"
        );
        assert_eq!(pool.reserved(), 0);
    }

    /// A corrupt inline DV fails before the data file's footer is read.
    #[tokio::test]
    async fn corrupt_inline_dv_fails_without_reading_the_footer() {
        let store = Arc::new(TestStore::new());
        let parquet = parquet_bytes(10, 10);
        let size = parquet.len() as u64;
        store.put_bytes(DATA_PATH, parquet).await;
        let mut payload = portable_bytes(&rows_1_and_3_deleted());
        payload[0] ^= 0xff;
        let file = DvScanFile {
            file: PartitionedFile::new(DATA_PATH, size),
            file_path: format!("memory:///{DATA_PATH}"),
            dv: Some(DeltaSparkDvDescriptor {
                storage_type: "i".to_string(),
                absolute_path: None,
                inline_data: Some(payload.clone()),
                offset: None,
                size_in_bytes: payload.len() as i32,
                cardinality: 2,
            }),
            data_store: Arc::clone(&store) as Arc<dyn ObjectStore>,
            dv_store: None,
        };
        let runtime_env = Arc::new(RuntimeEnv::default());

        let err = attach_access_plans(runtime_env, &test_store_url(), vec![file])
            .await
            .unwrap_err();

        assert!(err.to_string().contains("Invalid deletion vector"), "{err}");
        assert_eq!(store.reads(DATA_PATH), 0, "no footer read should be issued");
    }
}
