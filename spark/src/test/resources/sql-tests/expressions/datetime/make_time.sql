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

-- MinSparkVersion: 4.1
-- Config: spark.sql.timeType.enabled=true
-- ConfigMatrix: spark.sql.ansi.enabled=true,false

statement
CREATE TABLE test_make_time(hours int, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time VALUES
  (0, 0, 0.000000),
  (12, 30, 45.123456),
  (23, 59, 59.999999),
  (1, 2, 3.500000),
  (0, 0, 0.000001),
  (NULL, 0, 0.000000),
  (12, NULL, 30.000000),
  (12, NULL, -0.000001),
  (12, 30, NULL),
  (NULL, NULL, NULL)

-- Spark rewrites make_time to a StaticInvoke of DateTimeUtils.makeTime.
query expect_native(staticinvoke)
SELECT hours, minutes, secs, make_time(hours, minutes, secs) FROM test_make_time ORDER BY hours, minutes, secs

-- literal hour, column minutes and secs
query
SELECT make_time(10, minutes, secs) FROM test_make_time ORDER BY minutes, secs

-- column hours, literal minutes and secs
query
SELECT make_time(hours, 15, 30.5) FROM test_make_time ORDER BY hours

-- all literals
query
SELECT make_time(0, 0, 0)

query
SELECT make_time(12, 30, 45.123456)

query
SELECT make_time(23, 59, 59.999999)

-- midnight
query
SELECT make_time(0, 0, 0.0)

-- one microsecond after midnight
query
SELECT make_time(0, 0, 0.000001)

-- end of day
query
SELECT make_time(23, 59, 59.999999)

-- null handling with literals
query
SELECT make_time(NULL, 0, 0)

query
SELECT make_time(12, NULL, 0)

query
SELECT make_time(12, 30, NULL)

-- integer seconds (implicit cast to decimal)
query
SELECT make_time(10, 20, 30)

query
SELECT make_time(1, 2, 0)

-- Coerce argument types to the upstream kernel's Int32, Int32, Decimal(16,6) signature.
statement
CREATE TABLE test_make_time_coercion(
  tiny_hour tinyint,
  big_hour bigint,
  tiny_minute tinyint,
  big_minute bigint,
  int_seconds int,
  double_seconds double,
  decimal_seconds decimal(10,2),
  string_seconds string
) USING parquet

statement
INSERT INTO test_make_time_coercion VALUES (1, 2, 3, 4, 5, 6.5, 7.25, '8.75')

query expect_native(staticinvoke)
SELECT
  make_time(tiny_hour, tiny_minute, int_seconds),
  make_time(big_hour, big_minute, double_seconds),
  make_time(tiny_hour, big_minute, decimal_seconds),
  make_time(big_hour, tiny_minute, string_seconds)
FROM test_make_time_coercion

-- A BIGINT hour outside INT range distinguishes ANSI cast overflow from legacy wrapping.
statement
CREATE TABLE test_make_time_bigint_overflow(hours bigint, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time_bigint_overflow VALUES (2147483648, 0, 0.000000)

statement
SET spark.sql.ansi.enabled=true

query expect_error(CAST_OVERFLOW)
SELECT make_time(hours, minutes, secs) FROM test_make_time_bigint_overflow

statement
SET spark.sql.ansi.enabled=false

query expect_error(HourOfDay)
SELECT make_time(hours, minutes, secs) FROM test_make_time_bigint_overflow

-- boundary valid values
query
SELECT make_time(0, 0, 0)

query
SELECT make_time(23, 0, 0)

query
SELECT make_time(0, 59, 0)

query
SELECT make_time(0, 0, 59.999999)

-- invalid hours - should throw error
query expect_error(HourOfDay)
SELECT make_time(24, 0, 0)

query expect_error(HourOfDay)
SELECT make_time(25, 2, 23.5)

query expect_error(HourOfDay)
SELECT make_time(-1, 0, 0)

-- invalid minutes - should throw error
query expect_error(MinuteOfHour)
SELECT make_time(12, 60, 0)

query expect_error(MinuteOfHour)
SELECT make_time(23, -1, 23.5)

-- invalid seconds - should throw error
query expect_error(SecondOfMinute)
SELECT make_time(12, 30, 60.0)

query expect_error(SecondOfMinute)
SELECT make_time(23, 12, 100.5)

query expect_error(SecondOfMinute)
SELECT make_time(0, 0, -1.0)

-- Replacing the NULL minute exposes the negative fraction in the seconds column.
query expect_error(SecondOfMinute)
SELECT make_time(hours, 0, secs) FROM test_make_time

-- overflow seconds
query expect_error(SecondOfMinute)
SELECT make_time(1, 18, 4294967297.999999)

-- Each invalid input is read from its own one-row Parquet table so it reaches execution.
statement
CREATE TABLE test_make_time_bad_hour(hours int, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time_bad_hour VALUES (24, 0, 0.000000)

query expect_error(HourOfDay)
SELECT make_time(hours, minutes, secs) FROM test_make_time_bad_hour

statement
CREATE TABLE test_make_time_bad_minute(hours int, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time_bad_minute VALUES (0, 60, 0.000000)

query expect_error(MinuteOfHour)
SELECT make_time(hours, minutes, secs) FROM test_make_time_bad_minute

statement
CREATE TABLE test_make_time_bad_second(hours int, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time_bad_second VALUES (0, 0, 60.000000)

query expect_error(SecondOfMinute)
SELECT make_time(hours, minutes, secs) FROM test_make_time_bad_second

statement
CREATE TABLE test_make_time_large_seconds(hours int, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time_large_seconds VALUES (0, 0, 4294967297.999999)

query expect_error(SecondOfMinute)
SELECT make_time(hours, minutes, secs) FROM test_make_time_large_seconds

-- Seconds are validated before the hour, matching Spark's check order.
statement
CREATE TABLE test_make_time_negative_seconds_bad_hour(hours int, minutes int, secs decimal(16,6)) USING parquet

statement
INSERT INTO test_make_time_negative_seconds_bad_hour VALUES (24, 0, -1.000000)

query expect_error(SecondOfMinute)
SELECT make_time(hours, minutes, secs) FROM test_make_time_negative_seconds_bad_hour

-- time literal in comparison (make_time with all literals is constant-folded to a Time literal)
query
SELECT make_time(12, 30, 0) > make_time(11, 0, 0)

query
SELECT make_time(0, 0, 0) = make_time(0, 0, 0)

-- current_time() is foldable and produces a Time literal
query
SELECT current_time() IS NOT NULL
