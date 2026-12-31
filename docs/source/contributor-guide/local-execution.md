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

# Local Execution

Local execution is an experimental mode for Spark applications that run with a local master.
Instead of running a query as Spark tasks that each create and run a native plan, a `collect`
runs the whole query as one DataFusion graph inside a single Spark task, for every partition at
once. Other actions run the query as ordinary Comet execution; see result delivery.

The internal `spark.comet.exec.local.enabled` option, false by default, turns it on. A query
is admitted only as a whole. Every other query uses ordinary Comet execution.

## What is admitted

Admission runs in `CometRule`, on the plan that Comet's ordinary conversion produces. A query is
admitted when:

- the application's `SparkContext` is local (`local[N]`), so the query runs in this process;
- `spark.executor.userClassPathFirst` is off, since a child-first task class loader would load
  its own copy of the driver's result slots;
- the plan is a batch query and not a subquery being prepared;
- the converted plan is one native block, a tree of Rust-implemented Comet operators whose root
  carries the block's serialized plan, with no JVM input, broadcast or shuffle inside it;
- the block's only leaf is a `CometRangeExec`, so the range must be converted to Comet
  (`spark.comet.exec.range.enabled`), or a `CometNativeScanExec`, Comet's native Parquet scan;
- a scan reports no partitioning, so a bucketed scan, which reports its buckets' hash
  partitioning, is not admitted, and its files are not encrypted, since decrypting them needs
  the JVM;
- its expressions are deterministic, contain no subquery, including a scalar subquery or dynamic
  pruning in a scan's filters, and do not call back into the JVM, which the serialized plan is
  also checked for;
- it has between 1 and 1024 partitions.

A range's partitions are known when the plan is admitted. A scan's partitions are its file
partitions, which ordinary execution lists only when the query runs, so a `collect` lists them
then, as ordinary execution would, and runs as ordinary execution when there are none, as for a
scan whose partitions are all pruned, or more than 1024. It has the same file partitions as
ordinary execution, so the result has Spark's row order.

A root `CollectLimitExec`, which Spark plans for `take`, `head`, `show` and `limit`, is not
admitted: it collects through `executeTake`, which does not run locally, so such a query keeps
ordinary Comet execution. Admitted plans have no exchange or subquery, so AQE does not wrap them
and they are admitted whether or not AQE is enabled. When `spark.sql.adaptive.forceApply` wraps
one anyway, it is admitted when AQE plans its final stage.

## Execution

The admitted plan becomes `CometLocalResultExec` over `CometLocalExec`, a leaf whose RDD has a
single partition. That partition's task creates the native graph:

- The memory pool, spill directories and DataFusion session are those `Native.createPlan` creates
  for any Comet plan of the task: `create_execution_context` builds them, with Comet's function
  registrations and session settings, and the pool acquires memory from Spark through the task's
  `CometTaskMemoryManager`.
- The block's operators are created once per partition, by the planner for that partition, as a
  Spark task would create them. Partition `i` of the graph is the output of the operators created
  for partition `i`, so per-partition state such as a range slice is the same as with ordinary
  Comet execution. A partition's operators are created when it starts, on its own task, as a Spark
  task creates its plan only when it runs, so only the running partitions hold operators and
  what they copy from the serialized plan, such as a string literal. Partition 0 is planned up
  front, for the output schema and so that a plan the planner rejects fails before the query
  starts, and runs that plan when it starts.
- A scan's partition reads that partition's files. The JNI call takes each partition's serialized
  `NativeScan` with its files, as a Spark task receives them, and a partition's files are
  injected into a copy of the plan when the partition is planned, so only the files of all
  partitions are held for the whole query. One DataFusion scan with a file group per partition
  would avoid the copies, but the planner builds a scan for one task's files, in the object store
  of the first one, while a DataFusion scan has a single object store. By default DataFusion also
  lets a scan's partitions take each other's files, which would lose Spark's row order.
- `native/local` runs the partitions on Comet's Tokio runtime and delivers them in partition
  order, so the result has Spark's row order. Each partition plans and starts its operators on
  the runtime's blocking pool, since planning can block: creating an S3 object store waits on
  Comet's runtime, which panics on a worker. So a start that waits, for instance for a memory
  grant, holds up neither the pull nor a worker, and a partition's error, including a failure to
  start, is reported when its turn comes. Once a partition fails, no other starts, since none
  after it can be delivered.
- At most as many partitions run at once as Spark runs tasks, `spark.executor.cores` divided by
  `spark.task.cpus`, and another starts whenever one finishes, as Spark starts a task whenever
  one ends. A partition's operators register their memory consumers when it starts and are
  dropped when it finishes, so this also bounds how many share the task's memory pool. A
  finished partition waits for its turn with the batches it has not delivered, so a slow
  partition does not hold up the others. Whenever another partition would start, the bound is
  further divided among the executor's tasks running native plans, this one included: Comet's
  pools give each of those tasks an equal share of Spark's memory, so a partition gets what a
  task would. Partitions already running keep running, so a job that starts after a local query
  has started all its partitions still leaves those partitions less than a task's share, until
  they end.
- The running partitions do not wait for their turn to produce batches, so they all make
  progress, as Spark's tasks do. What they hold ahead of delivery is bounded by
  `spark.driver.maxResultSize`, the most a collect may bring to the driver; past it, each holds
  at most two batches until the earlier partitions are delivered. Once as many partitions as
  run at once are started and not delivered, another starts only below that bound, so finished
  partitions do not pile up their batches behind a slow one. These batches are not reserved
  in the memory pool: a reservation could not be given back when an operator later needs the
  memory, so it would fail queries that ordinary execution runs. Spark's own collect also holds
  its task results outside the execution pool, on the driver.
- All the partitions' memory consumers share the one task's pool, where ordinary execution gives
  each task its own share. Consumers that can spill each get a share of the task's pool, as they
  would of a task's. Consumers that cannot spill, such as a sort's merge, are bounded together by
  the pool, as the tasks' consumers are together, but no longer each by one task's share: one
  partition can take more than a task could, leaving less for the others.

`CometLocalExec` reports `UnknownPartitioning(1)`: its RDD is one partition, but its rows are
not clustered by anything. Spark's ordering of the block holds within each partition, so
`CometLocalExec` reports it only when it holds across the concatenated partitions: with one
partition, or when the partitions are ranges of a prefix of that ordering, as a range's slices
are. Sorting within partitions, for example, reports no ordering. `CometLocalResultExec` reports
the block's own partitioning and ordering, which hold for the partitions it returns.

Explain shows the native block under `CometLocalExec`, with the number of partitions for a range;
a scan's are known only once the query runs. Its operators do not report SQL metrics, and
a scan reports no input metrics to the task; `CometLocalExec` counts the rows and batches it
delivers.

A file that fails to read is named as ordinary execution names it. The native scan names the file
itself. When a read error does not carry the file's path, ordinary execution names the failing
task's file if the task reads only one. A local query records the partition whose turn it was when
it failed, and does the same with that partition's files.

## Result delivery

The JVM's pull polls the query's stream on its own thread, so a batch reaches it straight from
its partition's task; the read-ahead bound above is the only buffering. Exported
Arrow arrays use `prepare_output` and `NativeUtil`; an imported batch stays valid after its
native query is closed, until the JVM closes it. A pull returns "pending" after 50 ms, so that
the task can check whether it was killed. It waits by parking its thread rather than on a Tokio
timer, which only fires once a worker is free.

`CometLocalResultExec` sits above Spark's columnar-to-row transition. For `collect` it still
runs the single task as a Spark job, which keeps cancellation, job groups and SQL metrics, but
the task copies its rows into a driver-side slot instead of returning an encoded task result.
Spark would otherwise encode and compress every row in that one task and decode them on the
driver, all on one thread. While copying, the task counts uncompressed `UnsafeRow` bytes and
stops reading, which closes the native query, once they exceed `spark.driver.maxResultSize`;
the driver then fails the action. Spark instead counts each task's serialized, compressed
result, overhead included, so either can reach the limit first: rows that compress well reach
it here, and many small partitions reach Spark's. Classic PySpark's `collect()` goes through
the same path. On a non-local master the node uses Spark's ordinary collect.

Every other action reads the result as an RDD of the block's partitions: an iterator,
PySpark's `toLocalIterator()` included, fetches one partition at a time so that it holds at
most one, a tail scans partitions from the last one, and a cache, `df.rdd`, `foreachPartition`
or `localCheckpoint` keep the partitions for later reads. So `CometLocalResultExec` executes as
the ordinary native block, one Spark task per partition, for everything but `collect`, prepared
as ordinary planning prepares it: with the columnar-to-row transition Comet picks, and as
Spark's `RangeExec` for a bare range. The partitions these actions evaluate, and so the rows
they return and the errors they raise, are Spark's, and a cached result is scanned as many
partitions as without local execution.

## Lifecycle and cancellation

The JNI registry holds numeric, never reused IDs for at most 1024 live queries. EOF, early
termination and task completion remove an entry. A failed query stays until the JVM, having
read which partition failed, closes it. A concurrent pull holds an `Arc`, so a
close cannot free an entry that is being read, and cancellation wakes a waiting pull, so it waits
only for a poll the pull is already in. Each partition records when it has sent its last batch;
if the runtime stops it before that, the reader reports an error instead of a truncated result.

Closing a query drops its streams on the calling thread, as `releasePlan` does for an ordinary
plan without JVM input: cancelling a Tokio task only takes effect once a worker is free, and
every worker can be waiting, for instance in Spark's `acquireMemory` for memory those streams
hold. It then releases the context as `releasePlan` does, waiting briefly for the reservations
that tasks DataFusion operators spawned still hold, since they give them back only the next time
they yield. This applies however the query ends, including early on cancellation or the result
size limit.

## Testing

Build native code, including the JNI library, before the JVM suite, and never use Maven
`-pl`:

```shell
cd native
cargo test -p datafusion-comet-local
cargo test -p datafusion-comet --lib local::
cd ..
make core
./mvnw test -Dsuites=org.apache.comet.local.CometLocalExecutionSuite
```

The native tests cover partition-order delivery, the bound on running partitions and its
changes, partitions that finish before their turn, partition starts that wait, block or panic,
read-ahead, errors reported in a partition's turn and the partition they came from, no starts
after a failure, cancellation with busy workers, the pull that waits on its own thread, runtime
shutdown, and scan partitions that each read their own files.
`CometLocalExecutionSuite` compares admitted queries with Spark's results and order, and covers
ranges Spark would overflow, Parquet scans split into many partitions, partition pruning, scans
of no files or of more partitions than run locally, declined scans and expressions, AQE,
reported orderings, limits left to ordinary execution, iterators, tails, many partitions with
sorts in a small memory pool, caching and other RDD consumers, the result size limit, job and
task cancellation, unreadable files, and native errors. After each test it checks that no native
query, imported Arrow memory or result slot is left.
