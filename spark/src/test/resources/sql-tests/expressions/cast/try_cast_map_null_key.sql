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
-- A TRY cast that narrows a map key turns an out-of-range key into a null key, and Spark keeps the
-- row. Arrow's map format cannot hold a null key, so these casts must fall back to Spark rather
-- than fail. See #5995. What Spark returns is itself inconsistent between readers: its map holds a
-- null key internally, map_keys shows the null, and the other readers see 0.

statement
CREATE TABLE test_try_cast_map_key(id int, m map<bigint, int>) USING parquet

statement
INSERT INTO test_try_cast_map_key VALUES
  (1, map(1, 10, 9999999999, 20)),
  (2, map(2, 30)),
  (3, map()),
  (4, NULL)

query expect_fallback(map key that can fail)
SELECT id, try_cast(m AS map<int, int>) FROM test_try_cast_map_key ORDER BY id

query expect_fallback(map key that can fail)
SELECT id, map_keys(try_cast(m AS map<int, int>)) FROM test_try_cast_map_key ORDER BY id

query expect_fallback(map key that can fail)
SELECT id, element_at(try_cast(m AS map<int, int>), 0) FROM test_try_cast_map_key ORDER BY id

-- A plain cast wraps the key instead of nulling it, so it stays native
query expect_native(cast)
SELECT id, cast(m AS map<int, int>) FROM test_try_cast_map_key ORDER BY id

statement
CREATE TABLE test_try_cast_map_key_widen(id int, m map<int, int>) USING parquet

statement
INSERT INTO test_try_cast_map_key_widen VALUES (1, map(1, 10, 2147483647, 20)), (2, NULL)

-- A widening key cast cannot fail, so it cannot produce a null key and stays native
query expect_native(try_cast)
SELECT id, try_cast(m AS map<bigint, bigint>) FROM test_try_cast_map_key_widen ORDER BY id

-- These key casts cannot fail either, so they stay native
statement
CREATE TABLE test_try_cast_map_key_safe(
  id int, b map<boolean, int>, s map<string, int>, a map<array<bigint>, int>, n map<int, int>,
  t map<timestamp, int>) USING parquet

statement
INSERT INTO test_try_cast_map_key_safe VALUES
  (1, map(false, 10, true, 20), map('x', 10), map(array(1, 9999999999), 10), map(0, 10, 5, 20),
    map(timestamp'2024-01-01 00:00:00', 10)),
  (2, NULL, NULL, NULL, NULL, NULL)

query expect_native(try_cast)
SELECT id, try_cast(b AS map<int, int>) FROM test_try_cast_map_key_safe ORDER BY id

query expect_native(try_cast)
SELECT id, try_cast(s AS map<binary, int>) FROM test_try_cast_map_key_safe ORDER BY id

query expect_native(try_cast)
SELECT id, try_cast(n AS map<boolean, int>) FROM test_try_cast_map_key_safe ORDER BY id

query expect_native(try_cast)
SELECT id, try_cast(t AS map<bigint, int>) FROM test_try_cast_map_key_safe ORDER BY id

-- A failing element of an array key becomes a null element, so the key itself is never null
query expect_native(try_cast)
SELECT id, try_cast(a AS map<array<int>, int>) FROM test_try_cast_map_key_safe ORDER BY id

-- These key casts have no native path, but they cannot fail, so the codegen dispatcher keeps
-- them in Comet instead of falling back to Spark
query expect_dispatch(try_cast)
SELECT id, try_cast(b AS map<decimal(2, 0), int>) FROM test_try_cast_map_key_safe ORDER BY id

query expect_dispatch(try_cast)
SELECT id, try_cast(n AS map<binary, int>) FROM test_try_cast_map_key_safe ORDER BY id

query expect_dispatch(try_cast)
SELECT id, try_cast(t AS map<boolean, int>) FROM test_try_cast_map_key_safe ORDER BY id

-- Decimal to floating point, double to float, and timestamp to date cannot fail either, so they
-- stay native
statement
CREATE TABLE test_try_cast_map_key_safe_float(
  id int, d map<decimal(10, 2), int>, f map<double, int>, t map<timestamp, int>) USING parquet

statement
INSERT INTO test_try_cast_map_key_safe_float VALUES
  (1, map(CAST(1.25 AS DECIMAL(10, 2)), 10), map(CAST(1.5 AS DOUBLE), 20),
    map(timestamp'2024-01-01 00:00:00', 30)),
  (2, NULL, NULL, NULL)

query expect_native(try_cast)
SELECT id, try_cast(d AS map<double, int>) FROM test_try_cast_map_key_safe_float ORDER BY id

query expect_native(try_cast)
SELECT id, try_cast(d AS map<float, int>) FROM test_try_cast_map_key_safe_float ORDER BY id

query expect_native(try_cast)
SELECT id, try_cast(f AS map<float, int>) FROM test_try_cast_map_key_safe_float ORDER BY id

query expect_native(try_cast)
SELECT id, try_cast(t AS map<date, int>) FROM test_try_cast_map_key_safe_float ORDER BY id

-- Only the value cast can fail, which becomes a null value, so the key stays non-null and the
-- cast stays native
statement
CREATE TABLE test_try_cast_map_key_value(id int, m map<int, bigint>) USING parquet

statement
INSERT INTO test_try_cast_map_key_value VALUES (1, map(1, 9999999999, 2, 20)), (2, NULL)

query expect_native(try_cast)
SELECT id, try_cast(m AS map<bigint, int>) FROM test_try_cast_map_key_value ORDER BY id

-- Spark counts date to timestamp as an upcast, but it overflows for extreme dates and so can
-- still produce a null key under TRY
statement
CREATE TABLE test_try_cast_map_key_date(id int, m map<date, int>) USING parquet

statement
INSERT INTO test_try_cast_map_key_date VALUES
  (1, map(date_from_unix_date(1), 10, date_from_unix_date(2000000000), 20)),
  (2, NULL)

query expect_fallback(map key that can fail)
SELECT id, map_keys(try_cast(m AS map<timestamp, int>)) FROM test_try_cast_map_key_date ORDER BY id
