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

# Comet Metrics

## Spark SQL Metrics

Comet operators report the following metrics in the Spark SQL UI.

### CometBatchScan

| Metric      | Description                                                                                                                                                           |
| ----------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scan time` | Time spent reading batches from the wrapped DataSource V2 reader. Comet measures this time in nanoseconds and does not round it to the nearest millisecond per batch. |

Parquet scans through the DataSource V1 API appear in plans as `CometNativeScan` and report the
scan metrics described under [Native Parquet scans](#native-parquet-scans) rather than `scan time`.

### CometIcebergNativeScan

The native Iceberg scan reports two groups of metrics. The runtime metrics are produced in Rust
during execution; the planning metrics are Iceberg's own scan-report counters, computed by
Iceberg's Java planner on the driver and surfaced here so they show in the UI as they do for a
plain Spark + Iceberg `BatchScan`.

| Metric                                                                     | Description                                                                                                                                                                                                                                                                                                                                                |
| -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `number of output rows`                                                    | Rows produced by the scan.                                                                                                                                                                                                                                                                                                                                 |
| `number of bytes scanned`                                                  | Bytes read from storage, including data and delete files.                                                                                                                                                                                                                                                                                                  |
| `number of file splits processed`                                          | File scan tasks (splits) read by this scan.                                                                                                                                                                                                                                                                                                                |
| `number of file splits with filters not pushed for a narrower column type` | File scan tasks whose data file stores a filtered column with a narrower type than the table, so their filter is applied only after the scan ([#7138](https://github.com/apache/datafusion-comet/issues/7138)).                                                                                                                                            |
| `scan time`                                                                | Time spent in the native scan's record-batch polling, covering the iceberg-rust reader plus Comet's schema adaptation. It excludes time the stream spends waiting between polls, so it is decode/compute time, not end-to-end scan latency. This differs from the `scan time` under `CometBatchScan`, which times batch reads from a DataSource V2 reader. |

The planning metrics below mirror Iceberg's `ScanReport`. They are driver-side values known after
scan planning and do not change during execution.

| Metric                   | Description                                         |
| ------------------------ | --------------------------------------------------- |
| `totalPlanningDuration`  | Time Iceberg spent planning the scan.               |
| `totalDataManifest`      | Data manifests in the snapshot.                     |
| `scannedDataManifests`   | Data manifests read during planning.                |
| `skippedDataManifests`   | Data manifests skipped by partition/stat filtering. |
| `resultDataFiles`        | Data files selected for the scan.                   |
| `skippedDataFiles`       | Data files skipped by filtering.                    |
| `totalDataFileSize`      | Total size of the selected data files.              |
| `totalDeleteManifests`   | Delete manifests in the snapshot.                   |
| `scannedDeleteManifests` | Delete manifests read during planning.              |
| `skippedDeleteManifests` | Delete manifests skipped by filtering.              |
| `resultDeleteFiles`      | Delete files applied to the scan.                   |
| `skippedDeleteFiles`     | Delete files skipped by filtering.                  |
| `totalDeleteFileSize`    | Total size of the applied delete files.             |
| `equalityDeleteFiles`    | Equality delete files applied.                      |
| `positionalDeleteFiles`  | Positional delete files applied.                    |
| `indexedDeleteFiles`     | Delete files served from the delete-file index.     |

Iceberg's `numDeletes` (deletes applied at read time) is not reported: it is a Java-reader runtime
counter, and Comet reads through iceberg-rust, which exposes no deletes-applied count, so
the value would always be 0.

### CometHashAggregate

Comet aggregates with grouping keys report these additional metrics:

| Metric                               | Description                                                                                                                                  |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `rows bypassing partial aggregation` | Input rows passed through without partial aggregation. See [Adaptive Partial Aggregation](tuning/operators.md#adaptive-partial-aggregation). |
| `number of spills`                   | Number of times the aggregate spilled to disk.                                                                                               |
| `total spilled bytes`                | Bytes written to aggregate spill files.                                                                                                      |
| `number of spilled rows`             | Rows written to aggregate spill files.                                                                                                       |
| `peak native aggregate memory`       | Peak memory used by the aggregate. Not currently reported ([#5703](https://github.com/apache/datafusion-comet/issues/5703)).                 |

Spill bytes from Rust-implemented sorts, aggregates, and sort-merge joins are also added to Spark's
task-level `diskBytesSpilled` metric in every stage, not only in shuffle stages.

#### MIN/MAX Reader Filtering

When `spark.comet.exec.aggregate.dynamicFilter.enabled=true` is captured in an ungrouped partial
aggregate's plan, its metric map includes these counters. See
[MIN/MAX reader filtering](tuning/operators.md#minmax-reader-filtering) for eligibility and limits.

| Metric                                   | Description                                                                                                                               |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `dynamic_filter_minmax_filters_attached` | Executions that attach their improving MIN/MAX bound to a native Parquet reader.                                                          |
| `dynamic_filter_minmax_filters_skipped`  | Executions of an eligible MIN/MAX aggregate that skip reader attachment, including those exceeding the footer limits or using encryption. |

Plans rejected before reader attachment is attempted do not increment either counter. An attached
filter can still prune nothing, including when a file's schema adaptation disables pruning.

Reader work remains on the scan. Compare `output_rows`, `bytes_scanned`,
`row_groups_pruned_dynamic_filter`, and `row_groups_pruned_statistics` with filtering disabled.
`bytes_scanned` measures requested data/Bloom-filter ranges, excluding footer and page-index reads;
use `scan_io_metadata_bytes` to include the metadata work of inspecting footers. Row groups pruned
while reading a file increment `row_groups_pruned_dynamic_filter`; pruning when later files open
can instead increment `row_groups_pruned_statistics`. The statistics counter also includes other
predicates, so neither counter alone measures MIN/MAX savings. Page-index and decoder filtering
retain their existing `page_index_rows_pruned` and `pushdown_rows_pruned` counters. There are no
separate evaluated/pruned row counters on the aggregate.

### CometSort

`CometSort` reports these additional metrics:

| Metric                                                        | Description                                                                                         |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `number of spills`                                            | Number of times the sort spilled to disk.                                                           |
| `total spilled bytes`                                         | Bytes written to sort spill files.                                                                  |
| `number of small input batches combined into larger ones`     | Small input batches, such as shuffle blocks from many map tasks, combined before the sort.          |
| `number of batches produced by combining small input batches` | Batches the sort received from that combining. Zero means the sort got its input batches unchanged. |

The last two metrics appear only with `spark.comet.exec.sort.coalesceInput.enabled=true`. The
combining's time is included in the sort's `total time`.

### Hash Joins

A Comet shuffled hash join that can spill reports these additional metric keys. See
[Spilling Shuffled Hash Joins](tuning/operators.md#spilling-shuffled-hash-joins).

| Metric                  | Description                                                                                            |
| ----------------------- | ------------------------------------------------------------------------------------------------------ |
| `spill_count`           | Spill files written.                                                                                   |
| `spilled_bytes`         | Bytes written to spill files.                                                                          |
| `spilled_rows`          | Rows written to spill files. A row can be written more than once when its bucket is split again.       |
| `spilled_buckets`       | Build-side buckets written to disk because memory ran out.                                             |
| `split_buckets`         | Spilled buckets split again because they did not fit when read back.                                   |
| `chunked_buckets`       | Spilled buckets joined in chunks because splitting could not shrink them.                              |
| `chunk_replays`         | Reads of a chunked bucket's probe rows, one for each chunk of its build rows.                          |
| `chunk_replay_bytes`    | In-memory bytes of the probe rows those reads return.                                                  |
| `bloom_filtered_rows`   | Probe rows of spilled buckets that the bucket's key filter showed to match nothing, joined in memory.  |
| `sort_merge_joins`      | Joins run as sort-merge joins, because an inner join's probe rows matched many build rows each.        |
| `budget_overflow_bytes` | Memory the join reserved beyond its own estimate. It is accounted, but more than zero points at a bug. |

With `spark.comet.exec.join.dynamicFilter.enabled=true`, Comet's broadcast and shuffled hash joins
report these additional metric keys. See [Join Runtime Filters](tuning/operators.md#join-runtime-filters) for
eligibility and reader restrictions.

| Metric                                 | Description                                                                                                   |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `dynamic_filter_join_rows_evaluated`   | Probe rows evaluated by the runtime filter.                                                                   |
| `dynamic_filter_join_rows_pruned`      | Probe rows rejected by that filter before the hash probe.                                                     |
| `dynamic_filter_join_rows_bypassed`    | Probe rows passed through while the runtime filter is inactive.                                               |
| `dynamic_filter_join_eval_time`        | Time evaluating the runtime filter.                                                                           |
| `dynamic_filter_join_filters_attached` | Executions that attach their runtime filter to a native Parquet reader.                                       |
| `dynamic_filter_join_filters_skipped`  | Executions whose probe input is ineligible for reader attachment.                                             |
| `dynamic_filter_early_rows_evaluated`  | Rows evaluated before an intermediate join on this join's probe path.                                         |
| `dynamic_filter_early_rows_pruned`     | Rows rejected there before the intermediate join does its probe work.                                         |
| `dynamic_filter_early_rows_bypassed`   | Rows passed through while early filtering is inactive or has stopped after two nonempty all-matching batches. |
| `dynamic_filter_early_eval_time`       | Time evaluating that early filter.                                                                            |
| `dynamic_filter_merge_rows_evaluated`  | Buffered rows of an intermediate sort-merge join evaluated by the streamed-side upper bound.                  |
| `dynamic_filter_merge_rows_pruned`     | Buffered sort-merge rows rejected before sorting.                                                             |
| `dynamic_filter_merge_rows_bypassed`   | Buffered sort-merge rows passed through while the merge bound is inactive.                                    |
| `dynamic_filter_merge_eval_time`       | Time evaluating that sort-merge bound filter.                                                                 |

See [early filtering in join chains](tuning/operators.md#early-filtering-in-join-chains)
for placement and adaptive bypass behavior.

The row counters measure residual filtering of decoded probe or buffered batches. They exclude rows skipped
by the reader. An attached filter does not guarantee that any row groups are pruned: compare the
probe scan's `bytes_scanned` and `row_groups_pruned_statistics` with filtering disabled to assess
reader savings. Existing join, scan, and intervening filter metrics retain their own meanings.

### Local TopK

With `spark.comet.exec.topK.dynamicFilter.enabled=true`, eligible fused local TopK operators report
these counters. See [TopK Reader Pruning](tuning/operators.md#topk-reader-pruning) for the required
fusion option and reader restrictions.

| Metric                                 | Description                                                                  |
| -------------------------------------- | ---------------------------------------------------------------------------- |
| `dynamic_filter_topk_filters_attached` | Executions that attach their live TopK threshold to a native Parquet reader. |
| `dynamic_filter_topk_filters_skipped`  | Eligible TopK executions whose input cannot accept reader attachment.        |

These counters belong to the local TopK. An attached predicate may prune nothing, and a file's
schema adaptation can disable it to preserve conversion errors. Reader work remains on the scan:
`output_rows` counts rows emitted by the scan, `bytes_scanned` measures requested data/Bloom-filter
ranges (excluding footer and page-index reads), and page and decoder filtering use the existing
`page_index_rows_pruned` and `pushdown_rows_pruned` counters.

Row groups skipped by runtime pruning within a file increment `row_groups_pruned_dynamic_filter`.
When later files open, the reader can prune using the TopK threshold already available; those groups
increment `row_groups_pruned_statistics`. With one row group per file, the dynamic counter can remain
zero even when TopK skips most later groups. The statistics counter also includes pruning by other
predicates, so compare both counters and `bytes_scanned` with filtering disabled to assess TopK savings.
This feature adds no separate decoded-batch filter or evaluated/pruned row counters to the TopK.

### Exchange

Comet adds some additional metrics:

| Metric                            | Description                                                                                                                                      |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `native shuffle writer time`      | Total time in the native shuffle writer, excluding any child operators.                                                                          |
| `repartition time`                | Time to repartition batches.                                                                                                                     |
| `partition interleaving time`     | Time to interleave partitioned batches before writing them.                                                                                      |
| `encoding and compression time`   | Time to encode batches in Arrow IPC format and compress them with the configured codec (`spark.comet.shuffle.compression.codec`, default `lz4`). |
| `decoding and decompression time` | Time to decompress and decode shuffle blocks when they are read.                                                                                 |
| `number of spills`                | Number of native shuffle spills.                                                                                                                 |
| `disk spilled bytes`              | Actual bytes written to native shuffle spill files on disk.                                                                                      |
| `memory spilled bytes`            | Uncompressed Arrow backing-buffer and partition-index data before spilling.                                                                      |
| `number of input batches`         | Batches received by the native shuffle writer.                                                                                                   |

Comet exchanges also report Spark's standard shuffle read and write metrics, including when
Rust-implemented operators read shuffle blocks directly.

Disk and memory spilled bytes measure different representations of the same native shuffle spill.
Disk spill bytes count the actual bytes written to disk: compressed when shuffle compression is
enabled and uncompressed when `spark.shuffle.compress=false`. Memory spill bytes follow Spark's
`memoryBytesSpilled` semantics and include uncompressed in-memory Arrow backing-buffer and
partition-index data rather than their on-disk size. These values also appear in Spark's task
metrics and Spark UI as `diskBytesSpilled` and `memoryBytesSpilled`, respectively.

Memory spill bytes are cumulative across spills, not a peak-memory measurement or a count of
allocations unique across the whole task. Each spill counts the full capacity of its buffered
input allocations, deduplicating buffers shared by columns or batches in that spill, plus its
partition-index allocations. If a later spill buffers the same backing allocation again, it
contributes again. Whether input slices arrive in one batch or separate batches does not change
the accounting for identical spill boundaries. Other operators may still own the same buffers,
so this measures memory released from shuffle buffering, not necessarily a drop in process memory.

### Celeborn Shuffle

With the currently released Celeborn 0.6.x and 0.7.x clients, shuffle uses Celeborn's existing
Spark integration and reports its shuffle metrics in the Spark UI. Comet's operator metrics
still apply to the other parts of the query that run in Comet.

Spark's remote-read counters do not identify the storage destination: local shuffle files
fetched from another executor also count as remote reads. See
[Verifying the Shuffle Path](celeborn.md#verifying-the-shuffle-path) for plan and storage checks.

## Rust Operator Metrics

Setting `spark.comet.explain.native.enabled=true` will cause Rust plans to be logged in each executor. Metrics are
logged for each Rust plan (and there is usually one plan per task, so this is very verbose).

The SQL metrics that Rust plans report accumulate per task. When one task runs several Rust plans, such as a
coalesce without a shuffle that reads several partitions, each metric reports their sum, while the two memory
high-water marks, `peak_mem_used` and `build_mem_used`, report the largest value among them.

Here is a guide to some of these metrics.

### ScanExec

| Metric            | Description                                                              |
| ----------------- | ------------------------------------------------------------------------ |
| `elapsed_compute` | Total time spent in this operator, fetching batches from a JVM iterator. |
| `cast_time`       | Time spent casting columns to the requested data types during the scan.  |

### ShuffleWriterExec

| Metric                 | Description                                                                             |
| ---------------------- | --------------------------------------------------------------------------------------- |
| `elapsed_compute`      | Total time excluding any child operators.                                               |
| `repart_time`          | Time to repartition batches.                                                            |
| `interleave_time`      | Time to gather partitioned rows into output batches before writing.                     |
| `encode_time`          | Time to encode batches in Arrow IPC format and compress them with the configured codec. |
| `write_time`           | Time spent writing encoded data to its destination.                                     |
| `input_batches`        | Number of input batches.                                                                |
| `spill_count`          | Number of native shuffle spills.                                                        |
| `spilled_bytes`        | Actual bytes written to native shuffle spill files on disk.                             |
| `memory_spilled_bytes` | Uncompressed Arrow backing-buffer and partition-index memory spilled.                   |

### Native Parquet scans

Native Parquet scans expose these counters in the Spark SQL metric map as well as in the Rust
plan's metrics. Counters accumulate per scan operator; they do not instrument individual rows.

| Metric                                     | Description                                                                                                                                                                                                                  |
| ------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scan_io_data_bytes`                       | Bytes returned to the Parquet reader for projected data-page ranges.                                                                                                                                                         |
| `scan_io_metadata_bytes`                   | Bytes returned for footer prefetches, page indexes, and Bloom filters. A footer prefetch can also contain unused data bytes.                                                                                                 |
| `scan_io_footer_reads`                     | Storage reads of complete serialized footer payloads, counted once per metadata open. Plaintext payloads must decode successfully; encrypted payloads are counted before key retrieval/decryption, even if those later fail. |
| `scan_io_footer_bytes`                     | Serialized footer payload bytes, excluding the final eight-byte trailer. These bytes are already included in `scan_io_metadata_bytes`.                                                                                       |
| `scan_io_object_store_get_calls`           | Nonempty GET operations at the remote `ObjectStore` API, after range coalescing. Does not count transport retries or HEAD requests.                                                                                          |
| `scan_io_object_store_get_requested_bytes` | Requested coalesced range bytes at that API. A failed or partly consumed request can contribute requested bytes without the same number of response bytes.                                                                   |
| `scan_io_object_store_response_bytes_read` | Response bytes actually consumed at that API, including bytes fetched between coalesced ranges. Not HTTP wire bytes.                                                                                                         |
| `scan_io_metadata_cache_hits`              | Successful, cache-eligible metadata opens requiring no storage reads.                                                                                                                                                        |
| `scan_io_metadata_cache_misses`            | Successful, cache-eligible metadata opens requiring storage reads. Failed opens and encrypted opens, which bypass this shared cache, increment neither cache counter.                                                        |
| `scan_io_metadata_prefetches`              | Opens that used a load which read storage ahead of them, started when the previous file opened (`spark.comet.parquet.prefetchNextFileMetadata.enabled`). Each also counts as a cache miss.                                   |
| `row_groups_pruned_dynamic_filter`         | Row groups skipped by a runtime predicate whose value changes during execution, such as a local TopK threshold or MIN/MAX bound.                                                                                             |

Reader-level and object-store bytes are two views of the same reads; do not add them together.
Likewise, footer bytes are a subset of metadata bytes, not a third reader-level category. A warm
metadata-cache hit contributes no new metadata or footer I/O. A prefetched load's footer and
metadata bytes count when the prefetch reads them, so a prefetch that no open uses, because the
scan stopped early or pruned the file before opening it, adds bytes with no matching cache miss and
no `scan_io_metadata_prefetches`.
A valid plaintext footer followed by a page-index failure still contributes footer bytes; an
invalid plaintext footer does not.

Remote counters follow the backend selected during object-store construction, including Comet's Rust
S3 (`s3`/`s3a`), GCS (`gs`), Azure (`az`, `adl`, `azure`, `abfs`, `abfss`), and HTTP(S) stores.
Configured S3-compatible aliases are normalized before this classification.
Local files, in-memory stores, and HDFS/custom backends (including cloud-looking schemes selected
through `fs.comet.libhdfs.schemes`) retain reader-level counters but have zero remote counters.
The wrapper around these cloud stores observes default range coalescing; custom `get_ranges`
implementations require an explicit accounting contract before being composed with that wrapper.

For data-bearing scans, comparing remote response bytes with reader data bytes can reveal
coalescing and metadata overhead. For a metadata-only scan, data bytes are zero: report the
metadata and remote totals instead of dividing by zero. Cancellation can leave late asynchronous
work outside the final metric snapshot; these counters are not a guarantee of complete network
traffic accounting after cancellation.

### S3 HTTP attempts and retries

Native Parquet scans of S3 paths also count the GETs observed by the HTTP connector and their
retries, after range coalescing, without changing the retry policy:

| Metric suffix        | Meaning                                              |
| -------------------- | ---------------------------------------------------- |
| `http_observed_gets` | GETs reaching the instrumented HTTP connector.       |
| `http_retries`       | Calls after the first attempt for each observed GET. |

The total number of HTTP attempts is `scan_io_http_observed_gets` plus `scan_io_http_retries`.
Each scan counts only its own requests, even when scans share an S3 client.
Retries include HTTP-status retries, interrupted-body resumes, and Comet's location-scoped
re-routing after a permission error refreshes the credential locations. A nonzero retry count
can therefore reflect stale location credentials as well as S3 throttling or network failures.
HEAD requests, credential requests, bucket-region lookups, and redirects or protocol retries
handled inside reqwest are not counted.

Only scans using Comet's Rust S3 connector fill these counters. GCS, Azure, HTTP(S), local, and
HDFS scans always report zero, which does not mean their requests were never retried. This also
applies to S3 paths routed through HDFS by `fs.comet.libhdfs.schemes`. For a scan through Comet's
Rust S3 connector, `scan_io_http_observed_gets` normally matches
`scan_io_object_store_get_calls`, the number of GETs after range coalescing.

## Task-Level Input Metrics on Spark 4.1+

Comet's native scans populate `inputMetrics.bytesRead` from the existing `bytes_scanned`
counter. It counts requested data/Bloom-filter ranges through the Parquet reader's byte-read
methods, not all filesystem I/O. Footer and page-index reads through metadata loading bypass
this counter, and range coalescing can fetch more bytes than the logical ranges request. The
additional scan I/O metrics above expose those differences without changing `bytes_scanned`.
DataFusion's `scan_efficiency_ratio` still uses `bytes_scanned` as its numerator and has the same
blind spots; it is not the remote read-amplification ratio described above.

Spark 4.1 changed its own parquet reader to pre-open the `SeekableInputStream` and read the file
footer outside the `FileScanRDD.compute()` thread. Spark's `inputMetrics.bytesRead` is updated
from a Hadoop FileSystem thread-local byte counter that only captures reads on the
`compute()` thread, so reads serviced by the pre-opened stream's internal buffer go uncounted.
The under-count is largest when the file fits in the pre-fetched buffer (tiny files, unit test
sizes) and shrinks as files grow large enough that subsequent row-group reads cross the buffer
and trigger fresh FS reads on the `compute()` thread.

This is purely an observability difference: `inputMetrics.bytesRead` is reported to listeners
and the Spark UI but is not consumed by the planner, the optimizer, or AQE, so the discrepancy
does not affect query plans, partitioning, or correctness. Records read (`recordsRead`) is
unaffected and remains exactly equal between Comet and Spark.

If you compare Comet's `bytesRead` against vanilla Spark's on Spark 4.1+ (via the Spark UI or
the REST API), expect Comet's number to be substantially larger for small files, and closer to
Spark's for large files in that workload. Neither metric should be interpreted as complete
filesystem or network traffic accounting.
