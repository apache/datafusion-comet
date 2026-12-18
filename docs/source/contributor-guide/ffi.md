<!--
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

# Arrow FFI Usage in Comet

## Overview

Comet transfers Arrow data across the JVM/native boundary in two directions:

1. **JVM → Rust**: Native code pulls batches from the JVM over the
   [Arrow C Stream Interface](https://arrow.apache.org/docs/format/CStreamInterface.html). The JVM exports each
   per-partition iterator once as an `ArrowArrayStream`, and the Rust side pulls every batch through a single C
   callback.
2. **Rust → JVM**: JVM pulls batches from native code using `CometExecIterator` (or `LocalQueryIterator` for
   [local execution](local-execution.md)), via the
   [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html) (one `ArrowArray`/`ArrowSchema`
   pair per column of each batch).

The following diagram shows an example of the end-to-end flow for a query stage.

![Diagram of Comet Data Flow](/_static/images/comet-dataflow.svg)

Both scenarios use the same FFI mechanism but have different ownership semantics and memory management implications.

## Arrow FFI Basics

The Arrow C Data Interface defines two C structures:

- `ArrowArray`: Contains pointers to data buffers and metadata
- `ArrowSchema`: Contains type information

The Arrow C Stream Interface builds on these with a third structure:

- `ArrowArrayStream`: A stream of `ArrowArray`s sharing one `ArrowSchema`, pulled one at a time through a
  `get_next` C callback. This is how Comet transfers JVM-sourced input (see below).

### Key Characteristics

- **Zero-copy**: Data buffers can be shared across language boundaries without copying
- **Ownership transfer**: Clear semantics for who owns and must free the data
- **Release callbacks**: Custom cleanup functions for proper resource management

## JVM → Rust Data Flow (ScanExec)

### Architecture

When native code needs data from the JVM, it uses `ScanExec`, which is backed by an Arrow C Stream that the JVM
exports once per partition:

```
┌─────────────────┐
│  Spark/Scala    │
│ Iterator of     │
│ batches or rows │
└────────┬────────┘
         │ wrapped in an ArrowReader, exported once
         │ via Data.exportArrayStream
         ▼
┌─────────────────┐
│ ArrowArrayStream│ ── JVM side: one C stream struct per partition
│  (C struct)     │
└────────┬────────┘
         │ Arrow C Stream Interface
         │ (the Rust side pulls each batch via the get_next callback)
         ▼
┌─────────────────┐
│    ScanExec     │ ── owns an ArrowArrayStreamReader
│     (Rust)      │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   DataFusion    │
│   operators     │
└─────────────────┘
```

### Stream Export and Import

On the JVM side, `CometArrowStream` (in `execution/arrow/CometNativeArrowSource.scala`) wraps each per-partition
input in an `org.apache.arrow.vector.ipc.ArrowReader` and exports it once with `Data.exportArrayStream`. The reader
implementation depends on the source of the data:

- `RowArrowReader`: a Spark `Iterator[InternalRow]` (row input)
- `SparkColumnarArrowReader`: a non-Arrow Spark `ColumnarBatch`
- `ColumnarBatchArrowReader`: an Arrow-backed `ColumnarBatch` (retains its buffers before closing the input batch)

The exported `ArrowArrayStream`s are boxed into the `Array[Object]` that `CometExecIterator` / `CometExecRDD` pass
to `Native.createPlan`, one slot per scan input.

Not every slot is an Arrow stream. A slot serialized as `ShuffleScan` carries a `CometShuffleBlockIterator`, and
`ShuffleScanExec` decodes its compressed shuffle blocks inside the Rust plan without Arrow FFI.
`CometExecRDD.resolveInputObjects` classifies the slots, driven by which scan slots the serialized plan marked as
`ShuffleScan`. See [Direct Read](native_shuffle.md#direct-read-shufflescan) for that path.

On the native side, `planner.rs` reads each stream's `memoryAddress` and takes ownership through arrow-rs's
`ArrowArrayStreamReader::from_raw`, importing the schema once. `ScanExec::get_next_batch` then pulls each batch
through the stream's `get_next` callback. There is no per-batch JNI call and no per-column FFI export.
`ScanExec::pull_next` passes every imported column through `import_column`, which decodes invalid UTF-8 to Spark's
rendering and otherwise uses the column as imported, without a copy.

Java's allocator only guarantees 8-byte alignment, while arrow-rs needs `Decimal128` buffers 16-byte aligned. arrow-rs
realigns under-aligned buffers on import ([apache/arrow-rs#10030](https://github.com/apache/arrow-rs/pull/10030)), and
the `realigns_under_aligned_decimal128` test in `scan.rs` guards against an arrow downgrade that would bring back the
panic ([apache/arrow-rs#10028](https://github.com/apache/arrow-rs/issues/10028)).

### Errors from the JVM Producer

Arrow Java's exported stream catches whatever the reader throws in `get_next` and hands the Rust side only its text,
so the Rust side fails the plan with a `CometNativeException` built from that text. `CometArrowStream.stream` wraps
every reader to keep the throwable itself until the task completes, and `CometExecIterator` rethrows it in place of
the `CometNativeException`. The task then fails with the exception Spark would have thrown, such as a
`SparkArithmeticException` from an upstream plan. For an input of Arrow-backed `ColumnarBatch`es, the first batch
never takes this path: schema reconciliation reads it on the JVM before the stream is exported, so what it throws
propagates directly. A test of this path therefore has to fail a later batch.

### Schema Reconciliation

`CometArrowStream.reconcileStreamSchema` advertises the stream's schema from the actual `CometVector` types in the
first batch rather than the consumer's Spark-declared types. The Rust `ScanExec` already casts its input to the
declared scan-input schema in `build_record_batch`, so the truthful first-batch schema lets that cast fire; if the
two differ, it logs one deduplicated warning naming the operator, column, and type drift.

No input stream carries a dictionary. `RowArrowReader` and `SparkColumnarArrowReader` write plain vectors, and
`ColumnarBatchArrowReader` decodes a dictionary-encoded column on the JVM before export, which is why
`reconcileStreamSchema` advertises the dictionary's value type for it.

### Memory Layout

When a batch is transferred from the JVM to the Rust side:

```
JVM Heap:                           Native Memory:
┌──────────────────┐               ┌──────────────────┐
│ ColumnarBatch    │               │ FFI_ArrowArray   │
│ ┌──────────────┐ │               │ ┌──────────────┐ │
│ │ ArrowBuf     │─┼──────────────>│ │ buffers[0]   │ │
│ │ (handle)     │ │               │ │ (pointer)    │ │
│ └──────────────┘ │               │ └──────────────┘ │
└──────────────────┘               └──────────────────┘
        │                                   │
        │                                   │
Off-heap Memory:                            │
┌──────────────────┐ <──────────────────────┘
│ Actual Data      │
│ (e.g., int32[])  │
└──────────────────┘
```

**Key Point**: The C Stream shares compatible Arrow buffers without copying. Comet rebuilds a column that contains
strings when it needs to repair invalid UTF-8.

### Ownership and Lifecycle

For JVM columnar consumers, `CometNativeArrowSource` uses `CometArrowStream.readerBatchIter` to return batches
with independent vectors that retain the reader's buffers without copying the data. Closing a batch or its
columns leaves the source reader's reusable vector structure intact for its next batch. The iterator releases
the batch vectors when it advances, and closes the final batch, reader and allocator at task completion. A later
native plan's `ColumnarBatchArrowReader` retains the buffers before closing its input batch.

The Arrow C Stream Interface transfers ownership by reference count: the Rust side takes ownership of each imported
batch, so it is safe to buffer batches in operators such as `SortExec` or `ShuffleWriterExec` without a deep copy.

The whole per-partition stream is exported once, so the JVM allocates one `ArrowArrayStream` per partition rather
than a per-batch, per-column `ArrowArray`/`ArrowSchema` wrapper object pair. Lifecycle is anchored at the stream: when
`ScanExec` drops its `ArrowArrayStreamReader`, the stream's release callback fires synchronously back into the JVM
and closes the `ArrowReader` and its `VectorSchemaRoot`, releasing the reader's references. Each imported batch retains
its buffers for as long as it is referenced, so an operator that buffers many batches keeps the corresponding
JVM-side data alive.

## Rust → JVM Data Flow (CometExecIterator)

### Architecture

When the JVM needs results from a native plan:

```
┌─────────────────┐
│ DataFusion Plan │
│     (Rust)      │
└────────┬────────┘
         │ produces RecordBatch
         ▼
┌─────────────────┐
│  export_batch   │ ── fills one ArrowArray/ArrowSchema pair per column
│     (Rust)      │
└────────┬────────┘
         │ Arrow C Data Interface
         │ (structs allocated by the JVM, filled by the Rust side)
         ▼
┌─────────────────┐
│   NativeUtil    │ ◄─── CometExecIterator requests the next batch
│  (Scala side)   │      through JNI (default) or Java 25 FFM
└────────┬────────┘
         │ ColumnarBatch of CometVectors
         ▼
┌─────────────────┐
│ Spark and Comet │
│  JVM operators  │
└─────────────────┘
```

### Transfer Process

By default, `CometExecIterator.hasNext` fetches each batch through `NativeUtil.getNextBatch` with one JNI call.

1. `NativeUtil.getNextBatch` allocates one empty `ArrowArray`/`ArrowSchema` pair per output column from
   `CometArrowAllocator` and passes their memory addresses to
   `Native.executePlan(stage, partition, plan, arrayAddrs, schemaAddrs)`.
2. `executePlan` (in `jni_api.rs`) polls the native plan for its next `RecordBatch`, and `prepare_output` exports
   each column into its pair with `move_to_spark` (in `execution/utils.rs`). `move_to_spark` zeroes the column's
   offsets (see [Array Offsets](#array-offsets)), then writes an `FFI_ArrowArray` over the result, and an
   `FFI_ArrowSchema` built from its data type and field metadata, into the JVM-allocated structs. `executePlan`
   returns the batch's row count, or `-1` at the end of the output. With `spark.comet.debug.enabled` set,
   `prepare_output` first runs `validate_full` on every column.
3. At the end of the output, `NativeUtil` releases the unused structs. Otherwise `NativeUtil.importVector` imports
   each column with `ArrowImporter.importVector`, wraps it with `CometVector.getVector`, and returns the vectors as
   a `ColumnarBatch`.

`ArrowImporter` (in `spark/src/main/java/org/apache/arrow/c/`) imports every column through one shared
`SchemaImporter`. Arrow Java's own `Data.importField` creates a new `SchemaImporter` for each field, and each one
numbers dictionaries from 0, so two dictionary-encoded columns would collide in the shared `CDataDictionaryProvider`.

A [local execution](local-execution.md) query takes the same path through `LocalQueryIterator`, which calls
`NativeLocal.nextBatch` in place of `Native.executePlan`. `nextBatch` exports the next batch of the query with the same
`prepare_output`, and so with `move_to_spark`, and returns `-2` while none is ready yet, so that the task can check
whether it was killed between pulls.

### Optional Java 25 batch binding

The experimental Java 25 binding uses the Foreign Function and Memory API (FFM) for batch requests from
`CometExecIterator`. `FfmBatchBinding` resolves `comet_execute_plan_v1` in the library
that created the plan. Each iterator reuses one table of Arrow struct addresses.
The JNI and FFM bindings share the Rust functions that trace the call, execute the
plan and export each column. Both import the result through
`NativeUtil.getNextBatchFromStructs`, including cleanup on a partial export.

Plan creation and release, JVM callbacks, Arrow Java import and local execution
still use JNI. If a batch request fails, the plan holds the error until
`FfmBatchBinding.raiseError` passes it to the usual JVM exception handler or the plan
closes. The iterator never retries a failed request through another binding.

| Build                     | Cargo flags for `datafusion-comet`                                              | Maven profiles           | Batch request                    |
| ------------------------- | ------------------------------------------------------------------------------- | ------------------------ | -------------------------------- |
| Default                   | None                                                                            | `-Pspark-4.3`            | JNI                              |
| Both bindings             | `--features ffm-execute-plan`                                                   | `-Pspark-4.3,java25-ffm` | JNI by default, FFM when enabled |
| Omit the JNI batch symbol | `--no-default-features --features hdfs-opendal,delta,jemalloc,ffm-execute-plan` | `-Pspark-4.3,java25-ffm` | FFM required                     |

To enable FFM, use JDK 25 and pass
`--enable-native-access=ALL-UNNAMED -Dcomet.exec.ffm.enabled=true` to the driver
and executor JVMs. Start from a clean Maven build when changing profiles.
To verify that the batch request works without the JNI symbol, run these commands
from the repository root. The format check runs separately under JDK 17 because
the bundled Java formatter uses compiler APIs that changed in JDK 25.

```shell
(cd native && cargo build --locked -p datafusion-comet --no-default-features \
  --features hdfs-opendal,delta,jemalloc,ffm-execute-plan)
JAVA_TOOL_OPTIONS='--enable-native-access=ALL-UNNAMED -Dcomet.exec.ffm.enabled=true' \
  ./mvnw -Pspark-4.3,java25-ffm clean test -Dspotless.check.skip=true -Dtest=none \
  -Dsuites='org.apache.comet.exec.CometRangeExecSuite boundaries,org.apache.spark.CometExecIteratorLifecycleSuite prefetched batch'
```

The tests check ordered output across multiple batches and release of a batch
that the consumer never took. To check formatting, switch to JDK 17 and run
`./mvnw -Pspark-4.3,java25-ffm spotless:check`.

### Array Offsets

Arrow Java's C Data import ignores `ArrowArray.offset` at every level
([apache/arrow-java#88](https://github.com/apache/arrow-java/issues/88)) and reads each buffer from its start. arrow-rs
folds a slice into the buffers for almost every type, but a sliced `BooleanArray` keeps its bit offset, and a struct
exports offset 0 even when its children are sliced. So every array the Rust side exports to the JVM first goes through
`zero_offsets` (in `native/common/src/ffi_offsets.rs`), which re-slices boolean bitmaps to start at bit 0 at every
level and shares every other buffer. `move_to_spark` applies it to executed batches and decoded shuffle blocks, and
`JvmScalarUdfExpr` applies it to the inputs of the JVM UDF bridge. A new Rust-to-JVM export path has to call it too,
or sliced booleans reach the JVM misaligned
([#6288](https://github.com/apache/datafusion-comet/issues/6288)).

`zero_offsets` leaves the offsets of a sliced string, binary, list or map array as they are. arrow-rs slices those
arrays by moving the start of their offsets, so the JVM imports them with offsets that start past zero and with the
rows before the slice still at the front of the data buffer, or of the child vector for a list or map. The first slice
of an array starts at zero, but a list or map still has the elements of the later slices in its child. Reading values
through the offsets is correct, but Arrow Java 18.3's `VectorSchemaRootAppender` assumes offsets that start at zero and
folds those rows into the first value it appends, and `VectorUnloader` writes them into an IPC stream. So
`Utils.serializeBatches` rebases a broadcast batch's offsets with `VectorSchemaRoot.slice` before
`coalesceBroadcastBatches` appends it ([#6779](https://github.com/apache/datafusion-comet/issues/6779)), and
`CachedBatchIpc.serialize` does the same before the in-memory cache writes a batch, so that a cached slice neither
stores nor reports the rows before it ([#6995](https://github.com/apache/datafusion-comet/issues/6995)). The Arrow
Python runner rebases the same way before it sends a batch to the worker. All three go through
`Utils.withRebasedOffsets`, and code that appends or writes imported vectors has to use it too.

### Ownership and Lifecycle

Rust exports the output buffers, and the JVM retains references to them without copying:

- The `FFI_ArrowArray` that `move_to_spark` writes holds a reference to the column's arrow-rs buffers, and its release
  callback drops that reference.
- On import, Arrow Java wraps each arrow-rs buffer in an `ArrowBuf`. Closing the last `ArrowBuf` over an imported
  column runs the export's release callback. The buffers remain live while any owner still holds a reference.
- `CometExecIterator` closes the batch it returned when the consumer next calls `hasNext` or `next`, and on
  `close()`. A batch is therefore valid only until the consumer asks for the next one, and a consumer that keeps the
  data longer has to copy it.
- `LocalQueryIterator` closes its batches the same way. A batch it returned stays valid after the native query is
  closed, until the JVM closes the batch.

By the time the JVM receives a batch, the Rust side has usually stopped reserving it in the memory pool, but it stays
resident until the JVM closes it. See [Crossing the FFI boundary](memory_management.md#crossing-the-ffi-boundary).

## Memory Ownership Rules

### JVM → Rust

| Scenario  | Ownership                     | Action Required                                                                                                        |
| --------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| All cases | Rust retains imported buffers | None; the C Stream transfers ownership by reference count. Dropping the stream reader releases the reader's references |

### Rust → JVM

| Scenario  | Ownership                 | Action Required                                              |
| --------- | ------------------------- | ------------------------------------------------------------ |
| All cases | Rust exports, JVM retains | JVM must call `close()` to trigger the Rust release callback |

## Further Reading

- [Arrow C Data Interface Specification](https://arrow.apache.org/docs/format/CDataInterface.html)
- [Arrow C Stream Interface Specification](https://arrow.apache.org/docs/format/CStreamInterface.html)
- [Arrow Java FFI Implementation](https://github.com/apache/arrow/tree/main/java/c)
- [Arrow Rust FFI Implementation](https://docs.rs/arrow/latest/arrow/ffi/)
