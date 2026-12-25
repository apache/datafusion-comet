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

-- A constant time zone that Spark's getZoneId rejects is routed through the JVM
-- codegen dispatcher. Spark's generated code parses a constant time zone once,
-- before reading any row, so it raises even when every timestamp is NULL; the
-- Rust kernel parses only non-NULL rows and would return NULL instead.
-- ConfigMatrix: spark.sql.session.timeZone=UTC,America/Los_Angeles

statement
CREATE TABLE test_futc_dispatch(ts timestamp) USING parquet

statement
INSERT INTO test_futc_dispatch VALUES
  (timestamp('2015-07-24 00:00:00')),
  (timestamp('2015-01-24 00:00:00')),
  (timestamp('1969-12-31 23:59:59')),
  (NULL)

-- a constant time zone Spark accepts still runs in Rust
query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'PST') FROM test_futc_dispatch

-- a NULL constant time zone returns NULL
query
SELECT from_utc_timestamp(ts, CAST(NULL AS STRING)) FROM test_futc_dispatch

-- Spark 3.5 and 4.x word these errors differently, so each pattern is text both versions
-- include. An empty time zone and an offset beyond 18 hours have none worth matching, so only the
-- plan test in CometExpressionSuite covers them.
query expect_error(Mars/Olympus)
SELECT from_utc_timestamp(ts, 'Mars/Olympus') FROM test_futc_dispatch WHERE ts IS NOT NULL

query expect_error(Mars/Olympus)
SELECT from_utc_timestamp(ts, 'Mars/Olympus') FROM test_futc_dispatch WHERE ts IS NULL

query expect_error(ROC)
SELECT from_utc_timestamp(ts, 'ROC') FROM test_futc_dispatch WHERE ts IS NOT NULL

query expect_error(ROC)
SELECT from_utc_timestamp(ts, 'ROC') FROM test_futc_dispatch WHERE ts IS NULL

query expect_error(america/los_angeles)
SELECT from_utc_timestamp(ts, 'america/los_angeles') FROM test_futc_dispatch WHERE ts IS NOT NULL

query expect_error(america/los_angeles)
SELECT from_utc_timestamp(ts, 'america/los_angeles') FROM test_futc_dispatch WHERE ts IS NULL

-- A constant time zone whose own evaluation fails. This suite excludes
-- ConstantFolding, so the expression reaches Comet unfolded but still foldable.
-- Spark evaluates it before reading any row, so it raises even for NULL timestamps.
statement
SET spark.sql.ansi.enabled=true

query expect_error(DIVIDE_BY_ZERO)
SELECT from_utc_timestamp(ts, CAST(1 / 0 AS STRING)) FROM test_futc_dispatch WHERE ts IS NOT NULL

query expect_error(DIVIDE_BY_ZERO)
SELECT from_utc_timestamp(ts, CAST(1 / 0 AS STRING)) FROM test_futc_dispatch WHERE ts IS NULL

statement
SET spark.sql.ansi.enabled=false
