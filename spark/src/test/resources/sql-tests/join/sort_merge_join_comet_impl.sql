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

-- Tests for Comet's own sort-merge join operator over every kind of column its output builder
-- copies or gathers.
--
-- The operator records each output batch as runs of rows: a range of rows, one row repeated, or
-- nulls. It copies runs that average at least 12 rows, for primitives, booleans, and strings and
-- binary without nulls, and gathers the other columns and shorter runs. Keys 0 to 9 have 40 rows
-- on the left and 20 on the right, so their runs are long enough to copy. Keys 400 to 499 have one
-- row on the left and two on the right, so their runs are a row or two long and a side switches
-- to a reference per row, and a right join streams two rows for each buffered one. Keys 600 to 799
-- have one row on each side, as in a 1:1 join, so a join with a condition holds their consecutive
-- pairs as diagonal runs. Keys 500 to 599 and the NULL keys match nothing.

-- Force a sort merge join: neither side may be broadcast, and hash joins are not preferred.
-- Config: spark.sql.autoBroadcastJoinThreshold=-1
-- Config: spark.sql.adaptive.autoBroadcastJoinThreshold=-1
-- Config: spark.sql.join.preferSortMergeJoin=true
-- Config: spark.comet.exec.sortMergeJoin.cometImpl.enabled=true
-- Batches of 7 rows split the runs and key groups, so the output gathers and joins key groups
-- that span batches. Batches of 8192 rows hold whole runs, so the output copies the long ones.
-- ConfigMatrix: spark.comet.batchSize=7,8192

-- ============================================================
-- Setup
-- ============================================================

statement
CREATE TABLE smj_kinds_l(
  k INT, b BOOLEAN, s STRING, ns STRING, bin BINARY, d DECIMAL(12, 2), ts TIMESTAMP)
USING parquet

statement
INSERT INTO smj_kinds_l
SELECT
  CASE WHEN id % 37 = 5 THEN NULL WHEN id < 400 THEN CAST(id % 10 AS INT) ELSE CAST(id AS INT) END,
  CASE WHEN id % 11 = 0 THEN NULL ELSE id % 3 = 0 END,
  concat('l', repeat('x', CAST(id % 7 AS INT))),
  CASE WHEN id % 8 = 0 THEN NULL ELSE concat('v', CAST(id AS STRING)) END,
  CASE WHEN id % 9 = 0 THEN NULL ELSE CAST(repeat('b', CAST(id % 5 AS INT)) AS BINARY) END,
  CASE WHEN id % 13 = 0 THEN NULL ELSE CAST(id * 1.01 AS DECIMAL(12, 2)) END,
  CASE WHEN id % 6 = 0 THEN NULL ELSE timestamp_micros(id * 1000003) END
FROM range(800)

statement
CREATE TABLE smj_kinds_r(
  k INT, b BOOLEAN, s STRING, ns STRING, bin BINARY, d DECIMAL(12, 2), ts TIMESTAMP)
USING parquet

statement
INSERT INTO smj_kinds_r
SELECT
  CASE
    WHEN id % 41 = 7 THEN NULL
    WHEN id < 200 THEN CAST(id % 10 AS INT)
    WHEN id < 400 THEN CAST(400 + (id - 200) DIV 2 AS INT)
    ELSE CAST(id + 200 AS INT)
  END,
  CASE WHEN id % 7 = 0 THEN NULL ELSE id % 2 = 0 END,
  concat('r', repeat('y', CAST(id % 5 AS INT))),
  CASE WHEN id % 6 = 0 THEN NULL ELSE concat('w', CAST(id AS STRING)) END,
  CASE WHEN id % 10 = 0 THEN NULL ELSE CAST(repeat('c', CAST(id % 4 AS INT)) AS BINARY) END,
  CASE WHEN id % 12 = 0 THEN NULL ELSE CAST(id * -3.07 AS DECIMAL(12, 2)) END,
  CASE WHEN id % 5 = 0 THEN NULL ELSE timestamp_micros(id * 7000001) END
FROM range(600)

-- Keys of the other types the join encodes: signed values around zero, NaN and both zeros, a
-- DECIMAL wider than 64 bits, and strings that are prefixes of each other. Each key has a few
-- rows on each side, and each side has keys the other lacks.
statement
CREATE TABLE smj_keys_l(id INT, f DOUBLE, dt DATE, dec DECIMAL(20, 2), s STRING) USING parquet

statement
INSERT INTO smj_keys_l
SELECT
  CAST(id AS INT),
  CASE
    WHEN id % 29 = 3 THEN NULL
    WHEN id % 29 = 5 THEN CAST('NaN' AS DOUBLE)
    WHEN id % 29 = 7 THEN CAST('-0.0' AS DOUBLE)
    ELSE (id % 50 - 25) / 4.0D
  END,
  CASE WHEN id % 17 = 2 THEN NULL ELSE date_add(DATE '1970-01-01', CAST(id % 60 - 30 AS INT)) END,
  CASE WHEN id % 19 = 4 THEN NULL ELSE CAST((id % 40 - 20) * 1234567890123.45 AS DECIMAL(20, 2)) END,
  CASE
    WHEN id % 23 = 6 THEN NULL
    WHEN id % 3 = 0 THEN repeat('ab', CAST(id % 7 AS INT))
    ELSE concat('k', CAST(id % 40 AS STRING))
  END
FROM range(300)

statement
CREATE TABLE smj_keys_r(id INT, f DOUBLE, dt DATE, dec DECIMAL(20, 2), s STRING) USING parquet

statement
INSERT INTO smj_keys_r
SELECT
  CAST(id AS INT),
  CASE
    WHEN id % 31 = 4 THEN NULL
    WHEN id % 31 = 6 THEN CAST('NaN' AS DOUBLE)
    WHEN id % 31 = 8 THEN 0.0D
    ELSE (id % 44 - 16) / 4.0D
  END,
  CASE WHEN id % 13 = 1 THEN NULL ELSE date_add(DATE '1970-01-01', CAST(id % 52 - 20 AS INT)) END,
  CASE WHEN id % 11 = 3 THEN NULL ELSE CAST((id % 36 - 12) * 1234567890123.45 AS DECIMAL(20, 2)) END,
  CASE
    WHEN id % 19 = 5 THEN NULL
    WHEN id % 3 = 1 THEN repeat('ab', CAST(id % 9 AS INT))
    ELSE concat('k', CAST(id % 48 AS STRING))
  END
FROM range(200)

-- ============================================================
-- Join types
-- ============================================================

query
SELECT * FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k

query
SELECT * FROM smj_kinds_l l LEFT OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT * FROM smj_kinds_l l RIGHT OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT * FROM smj_kinds_l l FULL OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT * FROM smj_kinds_l l LEFT SEMI JOIN smj_kinds_r r ON l.k = r.k

query
SELECT * FROM smj_kinds_l l LEFT ANTI JOIN smj_kinds_r r ON l.k = r.k

-- Two keys compare in the row format.
query
SELECT * FROM smj_kinds_l l FULL OUTER JOIN smj_kinds_r r ON l.k = r.k AND l.b = r.b

-- ============================================================
-- Key types
-- ============================================================

-- The join compares the keys of each type in its own encoding, which has to order them as the
-- sorts below the join do, or it drops matches. A DOUBLE key reaches the join normalized, so -0.0
-- matches 0.0 and NaN matches NaN.
query
SELECT * FROM smj_keys_l l FULL OUTER JOIN smj_keys_r r ON l.f = r.f

query
SELECT * FROM smj_keys_l l FULL OUTER JOIN smj_keys_r r ON l.dt = r.dt

query
SELECT * FROM smj_keys_l l FULL OUTER JOIN smj_keys_r r ON l.dec = r.dec

query
SELECT * FROM smj_keys_l l FULL OUTER JOIN smj_keys_r r ON l.s = r.s

-- ============================================================
-- Join conditions
-- ============================================================

-- Comet's operator filters the pairs of a join before it materializes them. A condition over both
-- sides, over one side, on strings, and one whose nulls fail. Spark moves a condition over one
-- side of an inner join below the join, so that one is on the kept side of a left join.
query
SELECT * FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k AND length(l.s) > length(r.s)

query
SELECT * FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k AND l.d + r.d > 0

query
SELECT * FROM smj_kinds_l l LEFT OUTER JOIN smj_kinds_r r ON l.k = r.k AND l.ns IS NOT NULL

query
SELECT * FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k AND l.ts < r.ts

query
SELECT * FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k AND l.b <> r.b

-- The join holds the columns only the condition reads but does not emit them.
query
SELECT l.k, r.bin FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k AND l.ns < r.ns

-- An outer join also outputs, with nulls, the rows that match on the key but whose pairs all
-- fail: the left rows of a left join, the right rows of a right join, and both of a full join.
query
SELECT * FROM smj_kinds_l l LEFT OUTER JOIN smj_kinds_r r ON l.k = r.k AND l.d + r.d > 0

query
SELECT * FROM smj_kinds_l l RIGHT OUTER JOIN smj_kinds_r r ON l.k = r.k AND length(l.s) > length(r.s)

query
SELECT * FROM smj_kinds_l l FULL OUTER JOIN smj_kinds_r r ON l.k = r.k AND l.ts < r.ts

query
SELECT r.k, l.bin FROM smj_kinds_l l FULL OUTER JOIN smj_kinds_r r ON l.k = r.k AND l.b <> r.b

-- ============================================================
-- Projections
-- ============================================================

-- The join keeps only the columns the projection reads, once each, in the join's order.
query
SELECT r.ns, l.d, r.ns, l.b FROM smj_kinds_l l FULL OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT r.ts, l.bin, r.k FROM smj_kinds_l l RIGHT OUTER JOIN smj_kinds_r r ON l.k = r.k

-- A projection that reads no column, one that computes, and one over a semi join.
query
SELECT count(*) FROM smj_kinds_l l RIGHT OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT r.d, l.k + 1, r.d FROM smj_kinds_l l LEFT OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT l.d FROM smj_kinds_l l LEFT SEMI JOIN smj_kinds_r r ON l.k = r.k

-- ============================================================
-- A window above the join
-- ============================================================

-- The join reports the order of its streamed keys, so Spark plans no sort between the join and a
-- window partitioned by them.
query
SELECT l.k, r.s, count(*) OVER (PARTITION BY l.k) FROM smj_kinds_l l JOIN smj_kinds_r r ON l.k = r.k

query
SELECT l.k, r.d, count(r.d) OVER (PARTITION BY l.k)
FROM smj_kinds_l l LEFT OUTER JOIN smj_kinds_r r ON l.k = r.k

query
SELECT r.k, l.ns, count(l.ns) OVER (PARTITION BY r.k)
FROM smj_kinds_l l RIGHT OUTER JOIN smj_kinds_r r ON l.k = r.k

-- A timestamp key reaches the join with its time zone, and the join reports the order of the key
-- as the window names it.
query
SELECT l.ts, r.s, count(*) OVER (PARTITION BY l.ts)
FROM smj_kinds_l l JOIN smj_kinds_l r ON l.ts = r.ts

-- ============================================================
-- A join above the join
-- ============================================================

-- Spark plans no sort between two sort-merge joins on the same key, so the second reads the first
-- in the order it reports, and a 1:1 join whose condition outputs rows with nulls must keep it. A
-- window above the join cannot tell, since each key of a 1:1 join is a partition of one row.
query
SELECT * FROM smj_kinds_l l LEFT OUTER JOIN smj_kinds_r r ON l.k = r.k AND l.b <> r.b
JOIN smj_kinds_r r2 ON l.k = r2.k
