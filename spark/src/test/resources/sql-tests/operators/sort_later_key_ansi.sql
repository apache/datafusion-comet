-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.


-- Spark's sorter computes only the first sort key for every row and evaluates a later key only
-- when the earlier keys tie, so a later key that can fail does not fail on a row Spark skips.
-- Comet evaluates every key over the whole batch, so a sort whose later key can fail runs on
-- Spark, unless the exchange beneath it already computed that key for every row
-- (https://github.com/apache/datafusion-comet/issues/7470).
-- Each table is one batch.

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.sql.adaptive.enabled=false

statement
CREATE TABLE ps(a int, b int) USING parquet

statement
INSERT INTO ps SELECT /*+ REPARTITION(1) */ * FROM VALUES
  (1, 2147483647), (2, 5), (3, 2147483647), (4, 7), (5, 9) AS t(a, b)

-- No two rows tie on a, so Spark never evaluates b + 1. Neither sort has an exchange beneath it.
query expect_fallback(can fail on rows that Spark's ordering skips)
SELECT a, b FROM ps SORT BY a, b + 1

query expect_fallback(can fail on rows that Spark's ordering skips)
SELECT a, b FROM (SELECT * FROM ps LIMIT 10) ORDER BY a, b + 1

query expect_fallback(can fail on rows that Spark's ordering skips)
SELECT a, b FROM ps SORT BY a, CAST(CAST(b AS STRING) AS INT) * 2

-- Later keys that cannot fail stay in Comet
query
SELECT a, b FROM ps SORT BY a, b

query
SELECT a, b FROM ps SORT BY a, b IS NULL, CAST(b AS BIGINT), try_add(b, 1)

-- The first key is computed for every row in both engines
query expect_error(ARITHMETIC_OVERFLOW)
SELECT a, b FROM ps SORT BY b + 1, a

statement
CREATE TABLE ps_ties(a int, b int) USING parquet

statement
INSERT INTO ps_ties SELECT /*+ REPARTITION(1) */ * FROM VALUES
  (1, 2147483647), (1, 5), (2, 7) AS t(a, b)

-- Rows tie on a, so Spark evaluates b + 1 and fails too
query expect_error(ARITHMETIC_OVERFLOW)
SELECT a, b FROM ps_ties SORT BY a, b + 1

-- A global sort over a range exchange: the exchange computes every sort key for every row in
-- Spark, so the later key stays in the native sort, and both engines fail on the overflow
statement
CREATE TABLE ps_safe(a int, b int) USING parquet

statement
INSERT INTO ps_safe SELECT /*+ REPARTITION(1) */ * FROM VALUES
  (1, 3), (2, 5), (3, 1), (4, 7), (5, 9) AS t(a, b)

query
SELECT a, b FROM ps_safe ORDER BY a, b + 1

query expect_error(ARITHMETIC_OVERFLOW)
SELECT a, b FROM ps ORDER BY a, b + 1

-- A hash exchange that partitions by the later key computed it for every row, so the sort stays
-- in Comet. One that partitions by another expression does not.
query
SELECT a, b FROM ps_safe DISTRIBUTE BY b + 1 SORT BY a, b + 1

query expect_fallback(can fail on rows that Spark's ordering skips)
SELECT a, b FROM ps_safe DISTRIBUTE BY a SORT BY a, b + 1

-- An inner sort-merge join on b + 1 reports a PartitioningCollection of both sides' hash
-- partitionings, and the left one holds the later key. Selecting both join columns keeps both.
statement
SET spark.sql.autoBroadcastJoinThreshold=-1

statement
CREATE TABLE ps_safe_r(a int, b int) USING parquet

statement
INSERT INTO ps_safe_r SELECT /*+ REPARTITION(1) */ * FROM VALUES
  (10, 3), (20, 5), (30, 9) AS t(a, b)

query
SELECT l.a, l.b, r.b FROM ps_safe l JOIN ps_safe_r r ON l.b + 1 = r.b + 1 SORT BY l.a, l.b + 1

-- With adaptive execution, Comet converts the plan before AQE coalesces the shuffle partitions,
-- so the sort still sees the exchange's hash partitioning
statement
SET spark.sql.adaptive.enabled=true

query
SELECT a, b FROM ps_safe DISTRIBUTE BY b + 1 SORT BY a, b + 1

query expect_fallback(can fail on rows that Spark's ordering skips)
SELECT a, b FROM ps_safe DISTRIBUTE BY a SORT BY a, b + 1

query
SELECT a, b FROM ps_safe ORDER BY a, b + 1

-- Without ANSI mode the key cannot fail and stays in Comet
statement
SET spark.sql.ansi.enabled=false

query
SELECT a, b FROM ps SORT BY a, b + 1

query
SELECT a, b FROM (SELECT * FROM ps LIMIT 10) ORDER BY a, b + 1
