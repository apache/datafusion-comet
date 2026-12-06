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

# Shuffle Tuning

Comet provides accelerated shuffle implementations that can be used to improve the performance of your queries.

To enable Comet shuffle, set the following configuration in your Spark configuration:

```
spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
spark.comet.shuffle.enabled=true
```

`spark.shuffle.manager` is a Spark static configuration which cannot be changed at runtime.
It must be set before the Spark context is created, except that on Spark 4.0 and later `CometPlugin`
sets it to `CometShuffleManager` if the application leaves it unset. You can enable or disable
Comet shuffle at runtime by setting `spark.comet.shuffle.enabled` to `true` or `false`.
Once it is disabled, the configured shuffle manager handles ordinary Spark shuffle dependencies
without Comet's shuffle implementation.

Applications that use Apache Celeborn set a different shuffle manager. See
[Celeborn guide](../celeborn.md).

## Shuffle Implementations

Comet provides two shuffle implementations: Native Shuffle and Columnar Shuffle. Comet will first try to use Native
Shuffle and if that is not possible it will try to use Columnar Shuffle. If neither can be applied, it will fall
back to Spark for shuffle operations.

### Native Shuffle

Comet provides a fully native shuffle implementation, which generally provides the best performance. Native shuffle
supports `HashPartitioning`, `RangePartitioning`, and `SinglePartition`, plus `RoundRobinPartitioning` when enabled
(see [Round-Robin Partitioning](../compatibility/operators.md#round-robin-partitioning)). Range partitioning keys must be
scalar types. Hash partitioning keys must be scalar types unless
`spark.comet.shuffle.native.partitioning.hash.nested.enabled=true`, which also admits struct, array, and (Spark 4.0
and later) map keys. That setting is disabled by default until the performance of the nested hashing paths has been
measured. Columns that are not partitioning keys may contain complex types like maps, structs, and arrays.

### Batching shuffle inputs to broadcast

The experimental `spark.comet.exec.broadcastExchange.producerCoalesce.enabled` setting combines small
local native shuffle batches before broadcast serialization. It is disabled by default. It
can reduce Arrow export, serialization, and driver assembly work when a broadcast build reads
many small shuffle blocks.

The broadcast must read directly from a local Comet native shuffle, including an AQE shuffle
read, and have only INT, BIGINT, BOOLEAN, STRING, or BINARY columns. Grouping preserves the
selected shuffle partitions and row order. Large batches pass through without a merge copy.

Reader buffers are outside Spark's execution memory pool. The contributor guide describes the
[grouping limits and memory lifetime](../../../contributor-guide/memory_management.md).

### Combining broadcast batches on the driver

The experimental `spark.comet.exec.broadcastExchange.parallelCoalesce.enabled` setting lets
four driver threads combine large hash broadcasts in parallel. It is disabled by default.
It can help when the build time of a broadcast exchange is high and many small Arrow IPC
streams reach the driver. It works independently of producer batching.

The build can contain up to 64 columns of type `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`,
`BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL`, `DATE`, `TIMESTAMP` or `TIMESTAMP_NTZ`. If any
column has another type, Comet combines the batches on one thread.

Both minimums below must be met. If many small batches take a long time to combine, try
lowering the size minimum. The estimate includes decoded values and null bitmaps. For
example, each Arrow decimal value takes 16 bytes regardless of its precision.

| Setting                                                               | Default | Allowed values                                                       |
| --------------------------------------------------------------------- | ------- | -------------------------------------------------------------------- |
| `spark.comet.exec.broadcastExchange.parallelCoalesce.minInputBatches` | 16      | At least 4, one batch per thread                                     |
| `spark.comet.exec.broadcastExchange.parallelCoalesce.minDecodedSize`  | 64 MiB  | A byte count or a size such as `32m`. Zero removes the size minimum. |

Lowering either minimum leaves the memory checks in place. One exchange per driver can use
the threads at a time. Comet checks available heap space and limits the workers' Arrow
allocations and existing Arrow allocations together to half the estimated driver overhead.
Codec buffers and other driver work can use additional memory.

Comet uses `spark.driver.memoryOverhead` when set. Otherwise, for YARN and Kubernetes
cluster drivers, Comet estimates the overhead from Spark's driver heap size, overhead factor
and minimum. For other drivers, including client and local mode, Comet assumes 384 MiB.

Check the number of parallel coalescing groups in the broadcast exchange metrics. Four means
the driver produced four streams in input order. Zero means it used ordinary coalescing.

Measure the whole join and executor memory before enabling this setting. With
`spark.comet.exec.broadcastExchange.shareDecoded.enabled` on, tasks on an executor share
the decoded batches. A hash join can use a single batch directly. With four batches, each
concurrent join task copies the build columns into its own combined batch. For example,
eight tasks joining on the same 96 MiB of build columns can use another 768 MiB for those
copies. The driver memory check does not cover them.

### Columnar (JVM) Shuffle

Comet Columnar shuffle is JVM-based and supports `HashPartitioning`, `RoundRobinPartitioning`, `RangePartitioning`, and
`SinglePartition`. This shuffle implementation supports complex data types as partitioning keys.

By default, Comet will convert a Spark `ShuffleExchangeExec` to columnar shuffle even when the shuffle's child is a
non-Comet (Spark) plan. The benefit is that the next query stage can start as native Comet execution, since the
shuffle output is already in Arrow format. The cost is a row to columnar conversion at the shuffle boundary on the
write side. To restrict columnar shuffle to cases where the child is already a Comet plan, set
`spark.comet.shuffle.convertFromSparkPlan.enabled=false`. Shuffles whose child is a Spark plan will then be left
as native Spark shuffles, which avoids the row to columnar conversion but means the downstream stage will also start
on Spark.

Setting `spark.comet.convert.shuffleInput.enabled=true` makes such a shuffle use native shuffle instead. Comet
converts the child's rows to Arrow, as the `spark.comet.convert.*` settings do for Spark scans, and shuffles the
batches natively. With hash partitioning that is usually faster than columnar shuffle, while with range partitioning
the two come out about even. This applies only where native shuffle supports the partitioning and Comet can convert
all of the child's columns, which rules out calendar intervals. A shuffle that hashes a string or a value computed
from a string stays on columnar shuffle, so that it partitions rows as Spark does. The converted batches are allocated
on the JVM outside Comet's memory pools. The setting is disabled by default.

### Automatic Revert to Spark Shuffle

When a Comet columnar shuffle, or a native shuffle over rows that `spark.comet.convert.shuffleInput.enabled` converted,
ends up between a partial and a final aggregate that Comet could not convert (both remain Spark `HashAggregateExec`,
`ObjectHashAggregateExec` or `SortAggregateExec` operators), Comet reverts it to Spark's built-in shuffle.
Keeping columnar shuffle between the two row-based aggregates would add `row -> Arrow -> shuffle -> Arrow -> row`
conversions with no Comet consumer on either side to benefit from columnar output. The final aggregate has to read the
shuffle directly, which a `SortAggregateExec` with grouping keys does not: it reads the shuffle through a sort, so that
shuffle is not reverted. Other shuffles between non-Comet operators are not reverted either.

This shifts the affected shuffles from Comet's off-heap memory pool back to the JVM execution memory pool. Clusters
tuned for a small JVM heap may see `ExternalSorter` spills on queries where this revert fires. Shuffle I/O may also
grow marginally because Spark's row-based serializer generally compresses less well than Comet's Arrow IPC format.

Each revert is logged at `INFO` level on the driver as `Reverting Comet shuffle to Spark shuffle between <parent>
and <child>`, which lets you correlate any unexpected behavior with this optimization.

This optimization is enabled by default and can be disabled by setting
`spark.comet.shuffle.revertRedundantColumnar.enabled=false`, in which case Comet will keep its shuffle
even when both of those aggregates run on Spark.

## Native Shuffle Writer Memory

The native shuffle writer buffers a task's output in memory and spills it to disk. By default
(`spark.comet.shuffle.native.maxBufferBytes=0`) it spills only when the memory pool denies an allocation, so it holds
as much of the task's share of the off-heap pool as it can get. That can leave a sort or an aggregation in the same
task without memory, and the large buffers it frees at the end of the task can stay resident in the native allocator,
adding to the executor's memory footprint.

Setting `spark.comet.shuffle.native.maxBufferBytes` makes the writer spill whenever it has buffered that many bytes.
The limit applies to each task's writer, so it does not grow with the size of the executor. A value such as `256m`
keeps the writer's footprint small at the cost of more spills and a slightly larger shuffle. Much smaller values write
small shuffle blocks, which slows down the stage that reads them.

## Shuffle Compression

`spark.comet.shuffle.compression.codec` controls the codec used to compress shuffle data written by
both Comet's native shuffle and the JVM columnar shuffle writer. Supported values are `lz4` (default),
`zstd`, and `snappy`. LZ4 favors CPU efficiency; ZSTD produces smaller shuffle files at higher CPU cost —
useful when shuffle I/O or network bandwidth is the bottleneck. When ZSTD is selected, the level is
controlled by `spark.comet.shuffle.compression.zstd.level` (default `1`).

With zstd, Comet also stores the offsets of string, binary, array and map columns as lengths before
compressing each shuffle block. Lengths compress much better than offsets: in our measurements, shuffle
files with such columns were 10% to 40% smaller, and zstd was no slower. This applies to native shuffle
and to JVM shuffle blocks without dictionary-encoded columns. A JVM shuffle block in which
`spark.comet.shuffle.jvm.preferDictionary.ratio` dictionary-encodes a column keeps the offsets of all
its columns, and Celeborn shuffle blocks keep theirs too.
`spark.comet.shuffle.compression.offsetsAsLengths.enabled` turns this off. LZ4 and snappy shuffle blocks
are written as before.

`spark.shuffle.compress=false` disables compression for Comet's native shuffle only. It has no effect on
the JVM columnar shuffle writer, which always compresses spill files with the codec above. Disabling
compression on the native path may result in faster shuffle times in certain environments, such as
single-node setups with fast NVMe drives, at the expense of increased disk space usage.
