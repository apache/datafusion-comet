<!---
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Spilling Shuffled Hash Join

Status: implemented as `SpillingHashJoinExec` in `native/operators/src/spilling_hash_join/`, tracked by [#2545].

## Summary

Comet's native shuffled hash join is DataFusion's `HashJoinExec`, and its build side must fit in the task's
share of the memory pool. When it does not, the task fails. That is why `spark.comet.exec.forceShuffledHashJoin`
is off by default and has a build-size guard ([#6384]).

This document describes a Comet operator, `SpillingHashJoinExec`, that turns the join into a hybrid hash join
when memory runs out. It splits both inputs by a hash of the join keys into buckets. Buckets that fit in memory
are joined right away, and the rest are spilled to disk and joined one bucket at a time afterwards. The operator
never implements join semantics itself. Every bucket is joined by a stock `HashJoinExec`, created from the join
Comet plans, so all of DataFusion's join types, residual filters and null handling are reused unchanged.
While nothing spills, the operator runs a plain `HashJoinExec` on the join's own inputs.

The new join is off by default (`spark.comet.exec.hashJoin.spill.enabled`, default `false`), and a plain
`HashJoinExec` runs. Comet's own test suites turn it on, so every Comet suite that plans a native shuffled hash join
runs it. The
Spark plan node and its name do not change. The join applies to shuffled hash joins only, because broadcast build
sides are already bounded by the broadcast threshold.

## Why Comet builds its own

DataFusion has an open design for this, [apache/datafusion#24768], but there is no agreed approach yet:

- The epic proposes a hybrid hash join with 16 buckets, recursive re-splitting and Bloom filters, implemented
  inside `HashJoinExec`.
- Review asked for a sort-merge fallback first. That fallback is [apache/datafusion#25217], open since 2026-09-12
  and waiting on reviewers.
- There is also a proposal to build spilling as a separate, experimental stream.

Comet's case is much simpler than the general DataFusion problem:

| DataFusion has to handle                                                     | Comet                                                                                                                                                                                            |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `CollectLeft` builds shared by many probe streams                            | Every shuffled hash join is `PartitionMode::Partitioned` (see the hash join planner in `planner/join.rs`), and each Spark task runs its own plan instance on one partition, so nothing is shared |
| Joins that promise their probe order to `EnforceSorting`                     | Comet does not run DataFusion's physical optimizer. The order contract exists only on the Spark side, where Comet decides eligibility (see [Ordering](#ordering))                                |
| Dynamic filters coupled to the build                                         | Comet's join runtime filter is opt-in (`spark.comet.exec.join.dynamicFilter.enabled`, default `false`) and can be left off for spilling joins                                                    |
| Null-aware (`NOT IN`) anti joins, which need global knowledge of build nulls | These are broadcast joins in Spark. Comet plans them as `CollectLeft` broadcast joins, which this design does not touch                                                                          |

So this design covers only Comet's case, and pieces of it can be offered upstream later. One candidate is the
separate experimental stream proposed on the epic.

## Background

### The failure without spilling

`HashJoinExec::collect_left_input` (DataFusion 55.2, `hash_join/exec.rs:2230`) reserves each build batch as it
arrives (`try_grow`, line 2268). After the last batch it reserves its estimate of the hash table (lines
2321-2338), about 19 bytes per build row with `u32` indices, on top of the batches. It then builds the table and
concatenates all build batches into one (line 2365). That copy is not reserved, so the process briefly
holds twice the build batches. Either `try_grow` can be refused. The error reaches the JVM as a
`CometNativeException` saying `Additional allocation failed for HashJoinInput[0] ...`, and the task fails.

Spark's own `ShuffledHashJoinExec` cannot spill either. `HashedRelation` is built against the task memory manager
and fails when it is short. Spark avoids this by planning a shuffled hash join only when asked to, by a hint or
`spark.sql.join.preferSortMergeJoin=false`, and when the build side is small and much smaller than the other
side (`canBuildLocalHashMapBySize` and `muchSmaller`). Under AQE it also plans one when every partition is under
`spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`. `forceShuffledHashJoin` is what takes Comet past
those limits.

### Comet facts the design depends on

- **Memory pool.** In off-heap mode the pool is `fair_unified` (default) or `greedy_unified`, and both refuse
  with `ResourcesExhausted`. A refusal has to be matched through `find_root()` and not as "any error", because
  a failed Spark acquire surfaces as `External`. On-heap mode does no accounting and is for tests only, so a
  spilling join cannot be triggered by the pool there.
- **Fair-pool shares.** `CometFairMemoryPool` limits each consumer that can spill to an even share of what the
  consumers that cannot spill leave of the task's share, among the active consumers that can spill and the sorts
  that have not started. Consumers that cannot spill take what Spark grants. The operator registers one consumer,
  which can spill, so the pool holds it to that share, and must not register one per bucket or per inner join,
  which would divide the share further.
- **Spill files.** DataFusion's `SpillManager` writes Arrow IPC files under Spark's local directories. Files
  are limited by `spark.comet.maxTempDirectorySize` and compressed with
  `spark.comet.exec.spill.compression.codec`. Temp files are deleted when they are dropped, so a cancelled task
  cleans up.
- **Batch ownership.** `ScanExec` imports JVM batches by reference count with no buffer reuse, so holding input
  batches across polls is safe.
- **Plan shape.** DataFusion builds on the left. For `BuildRight`, Comet calls `swap_inputs`
  in the hash join planner, which can add a `ProjectionExec` above the join to restore the column order.

## Design

### The property that makes this simple

Let the join have keys `K`, join type `J` (inner, left, right or full outer, semi, anti, or existence) and an
optional residual filter `F`. Split each side by `bucket(h(K))` for a hash function `h`. Then, for every `J`:

```text
join_J(build, probe)  =  ⊎ over buckets b of  join_J(build_b, probe_b)      (as multisets)
```

Two rows can match only if their keys are equal, and equal keys have equal hashes, so every matching pair is
inside one bucket. Whether a row is "matched" (outer, semi, anti and mark joins) depends only on pairs that
include it, and those are all in its bucket. A row with a null key matches nothing under
`NullEqualsNothing`, which is what Comet uses. It lands in exactly one bucket and is emitted there as unmatched
exactly once. The residual filter only narrows the candidate pairs, all of which are in the same bucket. The
one join this does not hold for is the null-aware anti join, whose result depends on whether any build row
anywhere is null. It is excluded.

As a result, `SpillingHashJoinExec` never needs to know what a join type means. It routes rows to buckets and
schedules stock `HashJoinExec` instances, each created with `with_new_children` from the `HashJoinExec` Comet
builds, already swapped for `BuildRight`. The probe-side helpers that a hand-written join would need
(`build_batch_from_indices`, `adjust_indices_by_join_type`, `apply_join_filter_to_indices`) are `pub(crate)`
in DataFusion 55.2, so the alternative would be copying them into Comet.

### States

```text
             build input
                 │
                 ▼
          ┌─────────────┐  all of build fits, plus table estimate
          │  Buffering  │─────────────────────────────────────────────┐
          └─────────────┘                                             ▼
                 │ first refused reservation               ┌────────────────────┐
                 ▼                                         │ InMemory: plain    │
          ┌─────────────┐  bucket by h(K) top bits,        │ HashJoinExec over  │
          │  Bucketed   │  destage the largest bucket       │ buffered batches + │
          │  build      │  on every refusal                 │ live probe stream  │
          └─────────────┘                                  └────────────────────┘
                 │ end of build
                 ▼
          ┌─────────────┐  resident rows → HashJoinExec(resident buckets)
          │  Resident   │  spilled-bucket rows → probe spill file of their bucket
          │  probe      │  then drain whatever probe input the inner join did not read
          └─────────────┘
                 │
                 ▼
          ┌─────────────┐  per spilled bucket: fits → HashJoinExec(build.Bi, probe.Bi)
          │  Spilled    │                     too big → re-split both files on the next bits
          │  pairs      │                     cannot shrink → see Skew
          └─────────────┘
```

### Fast path: nothing spills

The operator pulls the build stream and reserves each batch, as `collect_left_input` does. At end of input it
reserves everything the inner join will allocate (see [Memory accounting](#memory-accounting)). If that succeeds,
it creates the inner `HashJoinExec` over the buffered batches and the real probe stream, passed through
unchanged. Output, order and work are the same as a plain `HashJoinExec`'s.

The inner join runs with a private `TaskContext`. Its memory pool is a fixed-size sub-pool funded by the
operator's own reservation, so:

- the real pool sees one consumer, the operator's;
- the inner join cannot be refused because another task took memory between the check and its `try_grow`;
- if the estimate is too low, the sub-pool takes the excess from the task's pool and counts it in
  `budget_overflow_bytes`, and a refusal of the excess fails the query, so the estimate is meant to be exact: the
  tests assert that the excess stays zero.

The real build and probe children are executed with the real `TaskContext`, so operators below the join (scans,
another join, an aggregate) keep using the real pool. Only the inner `HashJoinExec` sees the sub-pool.

### Bucketed build

On the first refused reservation:

1. Hash the key columns of the buffered batches with `create_hashes` and a dedicated seed. The seed is
   independent of the inner join's table seed and of Spark's Murmur3 shuffle partitioning, which already
   grouped this task's keys.
2. Route rows by the top 4 bits into 16 buckets, with one `take` per bucket. A resident bucket keeps the parts as
   they are, about 512 rows of every 8192-row input batch, because its inner join concatenates its build batches
   anyway.
3. Destage the largest buckets to per-bucket spill files until the reservation fits again. Choosing the largest
   bucket also means a hot key's bucket goes first. A destaged bucket also gets a filter of its build keys, see
   [Probe filters](#probe-filters).
4. Route every later build batch the same way: resident rows are reserved, and rows of spilled buckets are
   appended to their files. Each further refusal destages the largest resident bucket.

Partitioning a batch needs a batch's worth of memory before the original can be dropped. The operator keeps a
small headroom reservation for this from the first batch onwards, sized from the largest batch seen. This is
the lesson of DataFusion's `sort_spill_reservation_bytes`: memory needed to react to pressure has to be held
before the pressure arrives.

At end of build, the operator reserves the table estimate for the resident buckets, destaging more buckets if
needed, and starts the inner join over the resident buckets.

### Resident probe

Each probe batch is hashed the same way:

- Rows of resident buckets go to the inner join, and so do rows with a null key and rows that the filter of their
  spilled bucket rejects. Each of those matches nothing, and the inner join emits it as the join type requires.
- The other rows of spilled buckets are appended to `probe.Bi`. A spill file's writer holds what it is given until
  it makes a full batch (see [Spill files](#spill-files)), and writes it at once when memory is short, so the probe
  phase cannot fail for lack of memory beyond its headroom.

**Trap:** `HashJoinStream` stops reading the probe side when the build side is empty and the join type cannot
produce rows from probe rows alone (`hash_join/stream.rs:526-536`). If every bucket spilled, the resident join
has an empty build and would leave the probe input unread, losing the probe rows of every spilled bucket. So
once the inner join ends, the operator drains the rest of the probe input itself, writing spilled-bucket rows
and dropping resident ones. Dropping them is correct, because the inner join only stops early when those rows
can produce no output.

### Spilled pairs

Spilled buckets are joined one at a time, after the resident join has released its memory. For bucket `i`, the
operator knows the rows of `build.Bi` and the memory they hold once read back. It reserves that memory plus the
table estimate, and on success runs a new inner join over the bucket's build rows and a stream of its probe file
(`read_spill_as_stream`). If the reservation is refused, both files are split into 16 children on the next 4 bits
of the same hash. The hash is recomputed from the key columns, which costs less than storing 8 bytes per spilled
row. The children are processed depth first, so a parent's files are deleted before the children's are created.
Four levels cover 16^4 times the per-task share.

`HashJoinExec` concatenates its build batches into one copy, and holds the batches and the copy at once while it
builds its table. Given a single batch it keeps the batch as it is, because arrow's `concat` returns a lone array
unchanged. So when every build column is flat, fixed-width, boolean, string or binary, the build file is read back
one batch at a time into buffers allocated once at their final size, from the value bytes its writer recorded for
each column, and the inner join gets that one batch. The bucket then needs about its own size in memory, not twice
that. A build side with nested, dictionary or view columns is read back compacted, batch by batch, and its copy is
reserved.

If a re-split leaves the largest child at about the size of its parent, the bucket is one key's rows, and no
amount of re-splitting will separate them. See [Skew](#skew).

Spilled pairs are a natural recovery point: the inputs are files that can be read again, and a hash join emits
nothing until its build completes. So when the pool refuses what a pair needs before its join starts, the pair is
split or joined in chunks instead.

### Probe filters

A probe row of a spilled bucket is written to disk and read back, only to find no match, whenever no build row of
the bucket has its key. Such a row matches nothing anywhere, so the resident join, where no build row has its key
either, can take it instead and emit it exactly as the bucket's join would, for every join type. In the benchmark,
half of the probe rows are like that.

When a bucket is destaged, the operator hashes its build rows into a Bloom filter, and adds every later build row
of the bucket. During the resident probe, a probe row that its bucket's filter rejects goes to the inner join.

- The lookup has to cost far less than writing and reading a row. A key sets four bits in one 64-bit word, taken
  from bits of the routing hash that routing at the first level leaves unused, so a lookup is one load and one
  comparison. Parquet's split block Bloom filter costs about 9 ns a lookup, as much as it
  saves.
- A bucket's final size is not known when it is destaged, so its filter grows as a scalable Bloom filter does: a
  filter sized for twice the rows so far, at 10 bits a key, and another of twice the size whenever the newest is
  full. A key is looked up in all of them. The false positive rate is about 2% for each.
- The filters' memory is reserved. A filter the pool refuses to grow is dropped, because a filter missing a key
  would send that key's probe rows to the wrong join. A filter that rejects fewer than one in eight of its first
  64K lookups is dropped too, because then its lookups cost more than they save.
- `bloom_filtered_rows` counts the probe rows the filters kept off disk.

### Null keys

All null-key rows hash alike, so they land in one bucket that re-splitting cannot shrink. They are still joined
correctly: the [chunked fallback](#skew) handles that bucket like any other that cannot shrink. A null key
matches nothing, so a later optimization can skip the probe replays for these rows:

- Null-key probe rows can be forwarded to the resident join, which emits them as unmatched where the join type
  requires that.
- Null-key build rows matter only for join types that emit unmatched build rows (full outer, and left or right
  outer when the build side is the outer side). They can be joined in fixed-size chunks against an empty probe
  stream, each chunk emitting its own unmatched rows.

This matters because many null keys on the outer side of an outer join is the most common way a real query
fills one bucket with "one key".

### Skew

One non-null key whose build rows exceed the budget cannot be split by hashing either. Such a pair is joined in
chunks. The build file is read in pieces that fit, and each piece is joined with a full replay of the pair's
probe file, again by a stock `HashJoinExec`. Memory stays bounded. The cost is one read of the probe file per
chunk, which is small next to the output that such a key produces.

Chunking is exact for every join type, once probe rows that can match in more than one chunk are tracked. With
DataFusion's join types after Comet's swap, where the build side is the left input:

| Join type                                           | Each chunk runs                                                                         | After the last chunk                                            |
| --------------------------------------------------- | --------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| `Inner`, `Left`, `LeftSemi`, `LeftAnti`, `LeftMark` | the join itself, because each build row is in one chunk and meets every probe row there | nothing                                                         |
| `Right`                                             | `Inner`, recording which probe rows matched                                             | emit the probe rows that never matched, with null build columns |
| `Full`                                              | `Left`, recording which probe rows matched                                              | as for `Right`                                                  |
| `RightSemi`                                         | `RightSemi`, emitting only rows not emitted before                                      | nothing                                                         |
| `RightAnti`                                         | `RightSemi`, recording which probe rows matched                                         | replay the probe file and emit the rows that never matched      |
| `RightMark`                                         | `RightSemi`, recording which probe rows matched                                         | replay the probe file and emit every row with its mark          |

A probe row is identified by its position in the replay, which is the same for every chunk. The replayed
batches carry it as an appended row-number column, which is dropped from the output. The matched set is a
bitmap with one bit per probe row of the pair, reserved like everything else. A residual filter needs nothing
extra, since only pairs that pass it count as matches.

Two other fallbacks were considered. Role reversal builds on the probe file when that is the small side, but
then the replays that chunking costs are cheap anyway. A sort-merge join for the pair would bring in the
sort-merge join costs listed under [Alternatives considered](#alternatives-considered).

### Sort-merge fallback

A hash join pays for every match: a step along the chain of build rows with the probe row's key, and gathers
from wherever those rows are in the build batch. Once the build side outgrows the CPU cache, most of them miss. A
sort-merge join pays once to sort both sides, and then reads each key's matches in order. So where probe rows
match many build rows each, a hash join loses to a sort-merge join whether or not it spills. In TPC-DS q72 at
scale factor 100, the join of `catalog_sales` and `inventory`, on the item alone with a residual filter, matches
each probe row with hundreds of build rows: its tasks take 179 s on average as a sort-merge join, 678 s as a
spilling hash join and over 1,000 s as a hash join without spilling. DataFusion tracks the hash join's cost in
[apache/datafusion#17494]. A DataFusion reproduction with q72's shape, 16 partitions of about 4M build rows with
100 rows a key, takes about 60 s with the hash join and 12 s with the sort-merge join on DataFusion 55.2 and on
main, and 17.5 s with the hash join of [apache/datafusion#26447], which stores each key's build rows together.

Spark's statistics cannot show this at planning time: without column statistics there are no distinct key
counts, and even those would not show how many probe rows match. The run does, through metrics that the inner
`HashJoinExec` keeps anyway: `avg_fanout`, whose numerator counts matches before the residual filter,
`input_rows`, `join_time` and `build_time`. An inner join switches at the first probe batch boundary where

- its probe rows have matched at least 16 build rows each on average,
- its probe has spent at least 20 ns on each match, which shows that the build side does not fit in the cache.
  In q72, a build side that fits takes about 10 ns a match, and one that does not 28 ns or more,
- and its probe has taken at least 4 times as long as its build. Sorting the build side costs about as much as
  building its hash table, so by then the hash join has spent more than switching costs, however much probe
  input is left. This is a rent-or-buy rule, which needs no estimate of the probe side's size.

The inner join reads its probe input through a handoff that checks the rule whenever the join asks for a batch.
When the rule holds, the handoff ends the input, the inner join finishes the batch it has, and a DataFusion
`SortMergeJoinExec` joins the build side with the rest of the probe input, which a `SortExec` sorts, reserving
from the task's pool and spilling. An inner join that may switch gets its build side as one batch, which is the
copy it would otherwise make itself, so that the sort-merge join can read the same batch. A `SortExec` could sort
that batch only by reserving twice its size at once, and could not spill it, so the operator sorts the batch's row
indices by the join keys instead, and the sort-merge join reads the rows in that order. The memory for that sort
is what the inner join's hash table, which it drops, had reserved. The `SortExec` of the probe side fails rather
than spills if it cannot reserve its merge memory (`sort_spill_reservation_bytes`) and its first batch, so before it
switches the handoff reserves what the index sort needs beyond the table, that merge memory, and what the sort
reserves for the probe batch it switches before, and releases it as the sort-merge join starts. The sort reserves
a batch's memory plus its size with each column sliced on its own, which counts a buffer that columns share once
for each column, and the handoff sizes the batch the same way. Without that memory the join carries on as
a hash join, and tries again at the next batch. After a switch, a spilled pair that follows is joined the same way,
with its build side read back as one batch and its indices sorted, when the pool grants its build side, the index
sort, the start of the probe side's sort and the probe file's read-ahead. A pair it does not is joined as a hash
join, which can split it or join it in chunks.

A join that has switched takes on limits that its hash join did not have:

- What the handoff reserves covers the probe sort's first batch. A later probe batch much larger than that one can
  fail the sort where the hash join would have completed.
- Under `fair_unified`, what the handoff reserved goes back to the pool as the sort-merge join starts, and the
  sort's two consumers then reserve their own. Their shares of the task's share can be smaller than what was
  admitted, so the sort can still fail after a successful admission.
- `SortMergeJoinExec` gathers every candidate pair's columns before it evaluates the residual filter, where
  `HashJoinExec` evaluates the filter first. A key with many matches and a wide variable-length or nested column
  can then overflow Arrow's 32-bit offsets, even when the filter rejects every match. Every filtered sort-merge
  join that Comet runs has the same limit.

The sort-merge join takes the inner join's residual filter with its columns reordered. In DataFusion 55,
`SortMergeJoinExec` passes a filter the left side's columns and then the right side's, whatever order the filter
lists them in, and the filter of a `BuildRight` join, swapped along with its inputs, lists the right side's first.
The fallback lists the left side's first until Comet moves to a DataFusion release with [apache/datafusion#25489].

Only inner joins switch. Each probe row is joined by the hash join or by the sort-merge join, and an inner join
emits the same rows either way. The other join types keep a record of which rows matched, which a sort-merge join
could not take over in the middle of the probe input; they could switch at a spilled pair's boundary, before the
pair is probed, but do not yet.

### Ordering

Spark's `ShuffledHashJoinExec` reports its streamed side's ordering for most join types (Spark 4.1.3
`ShuffledHashJoinExec.scala:58`, `HashJoin.scala:90`). The exceptions are full outer joins and outer joins whose
outer side is the build side. `CometHashJoinExec.outputOrdering` copies that ordering, and
`EnsureRequirements` and `RemoveRedundantSorts` may already have relied on it. Rows from spilled buckets are
emitted after the resident pass, so a spilling join does not keep its probe order.

So a join is eligible only when nothing above it relies on its output order. Spark reports no order for most
shuffled joins, because a shuffled join's streamed child is normally an exchange. When the streamed side is already
sorted below the join with no exchange in between, for example the output of another sort-merge join on the same
keys or a sorted bucketed scan, Spark reports that order, but it matters only if an operator above uses it.
`CometExecRule` walks up from each shuffled hash join, after the forced hash join rewrite:

- An operator that requires a child ordering relies on the order, because `EnsureRequirements` may have left it
  without a sort.
- The root of the plan relies on it, because `RemoveRedundantSorts` may have dropped a sort that the order
  satisfied.
- Only an operator that keeps its input's order without reading it asks its parent: a project, a filter, an
  expand, a union, a row or columnar transition, and a hash join for its streamed side.
- Only an operator that cannot see its input's order ends it: an exchange, an operator that sorts its input itself,
  the build side of a hash join, and a hash aggregate whose functions do not depend on the order of their input.
  `first`, `last`, `collect_list`, `collect_set`, `max_by`, `min_by`, `mode` and `listagg` do.
- Any other operator relies on the order, also one that reports no order, such as `mapPartitions`, a limit or a
  write, because it can still read its input in the order of a sort that `RemoveRedundantSorts` dropped. That holds
  whatever is above it: an exchange above `mapPartitions` discards the order only after the function has read it.

A join whose order nothing relies on is tagged, and its serde runs it with spilling. A spilling join reports no
output order. In TPC-H q21, the anti join of `NOT EXISTS` probes the output of the sort-merge join of `EXISTS` and
feeds a shuffle, so Spark reports an order for it that nothing uses, and it can spill. On the DataFusion side the operator reports `maintains_input_order = [false, false]`.

An outer join whose outer side is probed and sorted passes that order to the Rust plan as `streamed_sort_orders`
when Comet can check it, so that the join keeps its probe rows in place. A Rust-implemented operator above the join
in the same plan, such as an aggregate that groups in sorted mode, may then use the order where no Spark operator
does, which the walk above cannot see. A spilling join declares no order, so the aggregate would group in hash mode
instead, and an outer join whose probe input declares no order moves its unmatched rows. Such a join does not spill.

A join of another type passes the order of its probed side the same way when Comet can check that order and express
it natively, so that a Rust-implemented operator above it, such as a window, sees the order. When it is tagged, it
spills and passes no order instead.

`CometShuffledHashJoinStrategy`, which plans the forced hash joins, also decides where Spark sorts for a sort-merge join
it does not convert, such as a left semi join that builds its right side or a join whose build side is over the size
limit. It tags a join below that gives the kept join its order and partitioning with no sort or exchange between them:
one reached through projects and filters only, with as many keys as the kept join, where each key of the kept join is
the key in the same position on one side whose order `SortMergeJoinExec` reports, and all of them on the same side. That
side is the left or the right side of an inner join, the left side of a left outer, left semi, left anti or existence
join, the right side of a right outer join, and neither side of a full outer join. Keys taken from both sides of an
inner join give the order but not the partitioning, so Spark would still add an exchange and a sort. A tagged join stays
a sort-merge join, so Spark sorts its inputs rather than its output, and the joins below it are checked the same way, so
a chain of joins on the same keys stays sorted down to its first join. The planner plans a join before its children, so
the tag is in place when the join below is planned. AQE plans the same logical joins again, and a transform copies tags
onto the new nodes, so the tag is cleared as it is read. A join whose key types Comet's sort-merge join does not take is
not tagged, since a Spark sort-merge join costs more than a hash join and a sort. Neither is a join under a window or a
sort aggregate, a join reached through another join's streamed side, or a join on the same keys in another order or on
fewer or more keys, and Spark sorts their output where an operator reads it. In TPC-DS q95 at scale factor 100, sorting
the output of the inner joins below its two left semi joins took 72 s of task time, against 7 s for sorting their inputs
([#7893]). A selective join is the other way round: a 20M row table joined with a dimension filtered to 0.1% of its keys
took 563 ms with its inputs sorted, against 440 ms with its output sorted ([#7893]).

### Runtime filters

An inner join's dynamic filter would describe only the buckets it holds. Pushing it into the probe scan would
drop the rows of every spilled bucket. Inner joins are therefore always created without dynamic filters, and a
join with `spark.comet.exec.join.dynamicFilter.enabled` set uses either the filter or spilling, not both. A
filter built from every build row, resident or spilled, can come later. Min/max bounds and key domains can be
accumulated during routing.

### Memory accounting

The rule is to reserve, as far as it can be known, every byte the join holds, including bytes that a plain
`HashJoinExec` holds without reserving them:

- One consumer, registered as spillable. Every inner join runs in a sub-pool funded by that consumer's
  reservation, as described above.
- For each inner join, the operator reserves the inner join's own reservations: its build batches, the hash
  table estimate from the same `estimate_memory_size` call, and the visited bitmap for join types that need one.
- It also reserves the copy that `collect_left_input` makes when it concatenates the build batches, which
  DataFusion does not reserve. The copy is reserved for the duration of the inner build and released
  when the inner join first reads its probe input, by which point `collect_left_input` has dropped the
  originals.
- It reserves the hash of each row of the build batch that `collect_left_input` hashes at once, which it does not
  reserve either. When the build side is one batch, that is a hash for every build row. It is released with the
  copy.
- Also reserved: the parts that spill files' writers hold, the probe filters, two batches of read-ahead for each
  open spill stream, the per-batch hash and routing scratch, and the chunked fallback's matched bitmap. The bitmap
  is reserved before it is allocated, and the join fails if the pool refuses it, since neither splitting nor
  chunking can shrink it.
- A bucket being destaged stays reserved batch by batch until each batch is written. Its probe filter is reserved
  while the bucket is still held. If the pool refuses a filter for the whole bucket, the operator starts one sized
  for the first batch, which grows as the written batches release their memory. The
  scratch, the headroom, is three times the largest input batch: one copy while its rows are routed, and when a
  writer writes the parts it holds, one while they are concatenated and one while the result is encoded.
- A batch read back from a spill file can hold up to twice the memory it held when written, as `HashJoinExec`
  counts it. DataFusion 55.2 reads spill files in chunks of 128 KiB, and arrow's `StreamDecoder` assembles a
  message that spans chunks in a buffer that grows by doubling, then slices the batch's buffers from it. A small
  batch inside one chunk keeps the whole chunk.
  [apache/datafusion#24592] fixed both by reading each message into an allocation of its own size. It is in
  DataFusion 55.3.0, and Comet is on 55.2. A batch read
  from a compressed file also keeps that buffer when any of its buffers was stored uncompressed. So the build
  side of a spilled bucket, which the inner join holds whole, is read back into one batch (see
  [Spilled pairs](#spilled-pairs)), or for nested, dictionary or view columns with every batch copied into buffers
  of its own size, dictionary values and view data included. Either way it is reserved at what it held when
  written, with 64 bytes a buffer for rounding. Each batch of read-ahead is reserved at twice the written size of
  the file's largest batch.
- An inner join that reserves more than its budget still gets the memory from the task's pool, under the
  operator's consumer, and the excess shows in the `budget_overflow_bytes` metric. The tests assert that it stays
  zero.

A consequence is that a build side which a plain `HashJoinExec` only just fits in memory spills. That is intended:
the memory was in use either way, and only the accounting changes.

### Metrics

The operator reports `HashJoinExec`'s metric names, so `CometMetricNode.joinMetrics` works unchanged. Time
(`build_time`, `join_time`, `elapsed_compute`) and the `probe_hit_rate` and `avg_fanout` ratios add up across the
inner joins and are theirs. Rows, batches and memory are the operator's own, because the inner joins see only
some rows, the chunked fallback replays probe rows, and its final pass emits rows no inner join emits:

- `build_input_rows`, `build_input_batches`, `input_rows` and `input_batches` count what the operator reads. A
  plain `HashJoinExec` also counts its final pass over the build rows as probe input; the operator does not.
- `output_rows` and `output_batches` count what it emits.
- `build_mem_used` is the most memory it has reserved at once.

It adds DataFusion's spill metrics (`spill_count`, `spilled_bytes`, `spilled_rows`), which Comet already feeds
into the task's spill totals, and `spilled_buckets`, `split_buckets`, `chunked_buckets`, `chunk_replays`,
`chunk_replay_bytes`, `sort_merge_joins` and `budget_overflow_bytes`. The sorts of a sort-merge fallback report no metrics of their own yet.

### Spill files

DataFusion's writer for an open spill file, `InProgressSpillFile`, cannot be named outside DataFusion, and the
operator keeps one open file per spilled bucket. It writes Arrow IPC streams itself through the public
`SpillFile::open_writer`, with DataFusion's alignment and compression and with view arrays compacted first, and
reads them back with `SpillManager::read_spill_as_stream`. The writer counts toward
`spark.comet.maxTempDirectorySize`.

Routing hands a bucket's writer a part of about 512 rows of every input batch, and a split bucket's parts are
smaller again. Written as they come, every part costs an IPC message, an lz4 frame for each of its buffers, and
on reading back a decode and a probe batch of the inner join. So a writer holds its parts, reserved, until they
make a batch of the session's batch size or 256 KiB, and writes them as one batch. When the pool refuses the
memory for a part, the writer writes what it holds at once. With 16 writers on a side, the parts hold at most
4 MiB.

### Naming

The Spark plan keeps `CometHashJoinExec`, which explain output shows as `CometHashJoin`, so explain output and
the plan-stability golden files do not change. The native operator also displays as the `HashJoinExec` it runs,
so native explain output does not change either. Whether a join spilled shows in its metrics.

### Configuration

| Key                                                         | Default | Purpose                                                                                                                                                                                                      |
| ----------------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `spark.comet.exec.hashJoin.spill.enabled`                   | `false` | Run eligible shuffled hash joins with the spilling join. `false` runs a plain `HashJoinExec`. Comet's test suites set it to `true`                                                                           |
| `spark.comet.exec.hashJoin.spill.maxBuildBufferBytes`       | `0`     | Spill once the build side buffers this many bytes, even if the pool would grant more. `0` means spill only when the pool refuses. Tests set it low to force every join to spill                              |
| `spark.comet.exec.hashJoin.spill.sortMergeFallback.enabled` | `true`  | Let an inner join switch to a sort-merge join, see [Sort-merge fallback](#sort-merge-fallback). A testing key, `...sortMergeFallback.always`, switches every inner join after its first matching probe batch |

The second key follows `spark.comet.shuffle.native.maxBufferBytes`. It is also how the test suites run every
join through the spilling path, a lesson from DuckDB's `force_external` mode.

## Alternatives considered

- **Wait for DataFusion.** No agreed design yet, and Comet would also have to wait for a DataFusion release.
- **Sort-merge fallback for the whole join** ([apache/datafusion#25217]'s approach). This is simpler, but a
  build side 5% over budget pays for two full external sorts. DataFusion's sort-merge join also has known costs
  in Comet: high fan-out output ([apache/datafusion#26277]), and mark joins that buffer the whole outer side. It
  remains a candidate fallback for one skewed bucket.
- **Plan-time choice only.** [#6384] already keeps the sort-merge join for build sides over a size limit. It
  cannot see the task's memory share at run time, and an estimate can be wrong, so it complements spilling
  rather than replacing it.
- **Fork `HashJoinStream` into Comet.** This gives full control, but means owning around 3,000 lines of join
  semantics and keeping them in step with DataFusion.

## Testing

- **Rust, differential.** Run `SpillingHashJoinExec` and plain `HashJoinExec` on the same inputs and compare the
  outputs as multisets. Cover every join type, with and without a residual filter, null keys on either side,
  empty sides, duplicate-heavy keys, and forced spilling at levels 0, 1 and 2. Small `maxBuildBufferBytes` values
  make the recursion reachable with small data. Cover keys of decimal, date, timestamp, string view, binary and
  dictionary type, payloads of list, struct, large string, string view, dictionary, wide decimal, fixed-size
  binary and boolean type, and rows wide enough that spilled batches span DataFusion's read chunks.
- **Rust, failure paths.** Check that refusals are matched as `ResourcesExhausted`, that a Spark acquire error
  (`External`) is returned and not treated as a refusal, and that temp files are deleted on cancellation and on
  error.
- **Scala.** Run `CometJoinSuite` a second time with spilling forced for every eligible join. Add eligibility
  tests: no spilling when Spark reports an ordering, when the runtime filter is on, or for broadcast joins.
- **Queries.** Run TPC-H and TPC-DS correctness with spilling forced. Benchmark under stepped memory budgets
  against the sort-merge join: the failure without spilling, the cost of spilling, and no change when nothing spills.

## Performance

The measurements are in [#7057]. The runs at scale factor 100 predate `fair_unified`'s limit on each consumer that
can spill to a share of the task's share ([#7096], [#7630]). In summary:

- `CometHashJoinMemoryBenchmark` joins 4M build rows with 20M probe rows, with a native pool per task from 1024 MiB
  down to 64 MiB. The join completes for every join shape at every budget, including those where the join without
  spilling fails. While the build side fits, it costs the same as the join without spilling. When it spills, it is
  faster than Comet's sort-merge join in wall time and CPU time for every join shape: at 64 MiB the inner join takes
  787 ms and 3.2 CPU seconds, against 1152 ms and 5.2 CPU seconds.
- Reserving the concatenated copy (see [Memory accounting](#memory-accounting)) moves the spill point. At 192 MiB
  the join without spilling fits and this one spills.
- TPC-H at scale factor 100, with the forced shuffled hash join and 2 GiB of off-heap memory per executor, completes
  every query in 242.2 s, against 268.0 s with the sort-merge join. Without spilling, q21 fails. With 1 GiB, q21
  fails with spilling too, see [Future work](#future-work).
- TPC-DS at scale factor 100 with 2 GiB takes 945.7 s with the forced spilling hash join, against 975.1 s with the
  sort-merge join. q72 takes 384.6 s, against 377.1 s with the sort-merge join and 1,610 s without the
  [sort-merge fallback](#sort-merge-fallback), which switches q72's joins and no others.
- TPC-DS at scale factor 1000, with enough memory that nothing spills, is 8% faster in total with the forced
  spilling hash join than with the sort-merge join.
- Every query returned the same rows as with the sort-merge join, but for floating point noise in TPC-DS q39.

## Future work

1. **Leave memory for the operators that run after the build.** With a 1 GiB pool, TPC-H q21 failed with
   spilling when `fair_unified` limited each consumer to a share of the executor's whole pool: its anti join took
   most of the task's share for its build side, and a sort below its probe side then could not get the memory it
   needs to merge. `fair_unified` now holds each consumer that can spill to a share of the task's share, which
   leaves a sort that has not started its own share, so measure q21 again. The join could also keep resident only
   part of what the pool grants when its probe side has operators in the same native plan that need memory.
2. **Extend the sort-merge fallback.** Give the fallback's sorts metrics of their own, see [Metrics](#metrics).
   Hand the memory the handoff admits to the sorts rather than back to the pool, or keep the hash table until they
   have their reservations, see [Sort-merge fallback](#sort-merge-fallback). Evaluate the residual filter before
   gathering payload columns, or leave joins at risk of offset overflow as hash joins: Comet's own sort-merge join
   ([#7895]) is the natural place for the first.
   Switch the other join types at a spilled pair's boundary. The 20 ns threshold was set on a CPU with a large
   cache, so check it on one with a smaller cache, or derive it from the sizes of the build side and the cache.
3. **Make spilling cheaper.** In the native benchmark at 64 MiB, compressing spill files takes about 12% of the
   time, reading them back 6%, copying 10%, the inner joins' hash tables 15%, `take` 15% and routing probe rows 9%.
   Build a spilled bucket with nested, dictionary or view columns as one batch too, read the next spilled pair's
   files ahead while the current pair is joined, and revisit the fan-out of 16 buckets per level. Compaction
   handles view and dictionary columns at the top level only. One nested in a struct or a list is written and read
   back uncompacted, so it can spill far more than its data, and split and chunk buckets that would otherwise fit.
   Comet does not produce such columns today, but compaction should recurse into children the way the shuffle
   writer's `contains_view_type` does.
   Grow a chunk when the pool grants more than `chunk_bound` assumed, since each chunk replays every probe row of
   the bucket (`chunk_replays`, `chunk_replay_bytes`), and join a pair with the sides swapped when its probe side
   is the smaller.
   Track a chunked bucket's matched probe rows on disk when the pool refuses the bitmap, merging each chunk's
   matches into the previous ones in fixed-size blocks, as the probe rows replay in the same order every time.
4. **Decide how to account for the concatenated copy.** Measure RSS against reserved bytes under memory pressure,
   to see what the copy really costs. Then keep the reservation, or fix the copy upstream: `collect_left_input`
   could reserve it, which is the F1 item of [apache/datafusion#24768], or build it without holding all of its
   inputs at once.
5. **Widen eligibility and settle the defaults.**
   - Once joins can spill, `spark.comet.exec.forceShuffledHashJoin.maxBuildSize` decides only when a join spills,
     so its default limit could be lifted.
   - Joins whose output order an operator above may read are not eligible, and can still fail. Count them in the
     TPC-DS plans. Where an operator does read the order, keeping the sort-merge join may be better.
   - Joins that use `spark.comet.exec.join.dynamicFilter.enabled` are not eligible. The runtime filter could be
     built over every build row, resident or spilled, since bounds and key domains can be accumulated while
     routing.
   - Decide whether `forceShuffledHashJoin` can be on by default. Measure it at more memory sizes and on machines
     with smaller caches first. The sort-merge fallback is the run-time guard on fan-out that forcing the hash join
     by default needs, as in TPC-DS q72.
6. **Take what was learned upstream.** Search for existing issues before filing any.
   - Report to [apache/datafusion#24768]: joining each bucket with a stock `HashJoinExec`, the chunked fallback for
     each join type, and the Bloom filters that keep unmatched probe rows off disk.
   - `InProgressSpillFile` cannot be named outside DataFusion, because its module is `pub(crate)`. Ask for it to
     be exported.
   - Once Comet is on DataFusion 55.3 or later, which has [apache/datafusion#24592], read-back batches hold close
     to what they held when written, and the compacted read-back can be reconsidered.
   - arrow-rs compresses each IPC buffer with a new lz4 frame encoder, which allocates and zeroes its tables every
     time. Reusing the encoder was tried in [apache/arrow-rs#8423] and showed no gain on large buffers, but every
     buffer of a small batch pays for it.
   - `HashJoinExec` counts its final pass over the build rows as probe input in `input_rows`.
   - Drop `left_columns_first` once Comet is on a DataFusion with [apache/datafusion#25489], see
     [Sort-merge fallback](#sort-merge-fallback).
   - `collect_left_input` allocates the concatenated copy and the hash map's chain of row indices without
     reserving them.

## Working on it

The native code is in `native/operators/src/spilling_hash_join/`, and `mod.rs` there gives an overview.

- Native tests, from `native/`: `cargo test -p datafusion-comet-operators --lib spilling_hash_join`. The planner
  test, `cargo test -p datafusion-comet --lib -- hash_join`, links against the JVM, so on macOS it needs
  `DYLD_LIBRARY_PATH` set to the JDK's `lib/server` directory.
- Spark tests, after `make`: `./mvnw test -Dtest=none -Dsuites="org.apache.comet.exec.CometSpillingHashJoinSuite,org.apache.comet.exec.CometSpillingHashJoinGreedyPoolSuite,org.apache.comet.exec.CometJoinSpillingSuite,org.apache.comet.exec.CometJoinSortMergeFallbackSuite,org.apache.comet.exec.CometJoinSuite"`.
  The five suites are listed in the Linux and macOS PR workflows. `CometJoinSortMergeFallbackSuite` runs all of
  `CometJoinSuite` with every inner join that can spill switching to a sort-merge join after its first probe batch.
- The native benchmark, from `native/`: `cargo bench -p datafusion-comet-operators --bench spilling_hash_join`.
  Each case prints what it spilled before it is timed. To profile one case, pass `--profile-time 20 20MiB_lz4_frame`
  after `--`. On a machine with two kinds of cores, pin it with `taskset`, or the in-memory
  cases alternate between two speeds.
- The JVM benchmark:
  `make benchmark-org.apache.spark.sql.benchmark.CometHashJoinMemoryBenchmark`. `PROFILES` passes system
  properties through to narrow it, for example
  `PROFILES="-Dcomet.bench.joins=inner -Dcomet.bench.budgetsMiB=1024,128"`. The properties are listed in the
  benchmark's scaladoc. A full run takes several minutes and needs a quiet machine.
- The scale factor 100 runs use `benchmarks/tpc/run.py`, one `spark-submit` per query, with an engine config per
  arm. The hash join arms set `spark.comet.exec.forceShuffledHashJoin=true` and
  `spark.comet.exec.forceShuffledHashJoin.maxBuildSize=-1`, every arm sets `spark.memory.offHeap.size` and
  `spark.sql.shuffle.partitions`, and the fallback arms set
  `spark.comet.exec.hashJoin.spill.sortMergeFallback.enabled`. With event logs on and
  `spark.eventLog.logStageExecutorMetrics=true`, the logs give each query's join metrics, `sort_merge_joins`
  among them. Compare the rows of each query by count and a hash of its sorted rows.

[#2545]: https://github.com/apache/datafusion-comet/issues/2545
[#6384]: https://github.com/apache/datafusion-comet/pull/6384
[#7057]: https://github.com/apache/datafusion-comet/pull/7057
[#7096]: https://github.com/apache/datafusion-comet/pull/7096
[#7630]: https://github.com/apache/datafusion-comet/pull/7630
[#7893]: https://github.com/apache/datafusion-comet/pull/7893
[#7895]: https://github.com/apache/datafusion-comet/pull/7895
[apache/arrow-rs#8423]: https://github.com/apache/arrow-rs/issues/8423
[apache/datafusion#17494]: https://github.com/apache/datafusion/issues/17494
[apache/datafusion#24592]: https://github.com/apache/datafusion/pull/24592
[apache/datafusion#24768]: https://github.com/apache/datafusion/issues/24768
[apache/datafusion#25217]: https://github.com/apache/datafusion/pull/25217
[apache/datafusion#25489]: https://github.com/apache/datafusion/pull/25489
[apache/datafusion#26447]: https://github.com/apache/datafusion/pull/26447
[apache/datafusion#26277]: https://github.com/apache/datafusion/pull/26277
