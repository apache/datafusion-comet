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

-- Routes extract, date_part and datepart of interval fields (the ExtractANSIInterval* and
-- ExtractInterval* expressions) through the codegen dispatcher.

statement
CREATE TABLE test_extract_interval(n int, mo int, h int, mi int, s decimal(18,6)) USING parquet

statement
INSERT INTO test_extract_interval VALUES
  (5, 7, 1, 2, 3.5),
  (0, 0, 0, 0, 0),
  (-3, -7, -4, -59, -1.000001),
  (400, 11, 23, 59, 59.999999),
  (2, 25, 30, 75, 61.5),
  (NULL, NULL, NULL, NULL, NULL)

-- year-month interval
query expect_dispatch(extractansiintervalyears)
SELECT n, extract(YEAR FROM make_ym_interval(n, mo)), date_part('YEAR', make_ym_interval(n, mo)),
  datepart('YEAR', make_ym_interval(n, mo))
FROM test_extract_interval

query expect_dispatch(extractansiintervalmonths)
SELECT n, extract(MONTH FROM make_ym_interval(n, mo)), date_part('MONTH', make_ym_interval(n, mo))
FROM test_extract_interval

-- day-time interval
query expect_dispatch(extractansiintervaldays)
SELECT n, extract(DAY FROM make_dt_interval(n, h, mi, s)), date_part('DAY', make_dt_interval(n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractansiintervalhours)
SELECT n, extract(HOUR FROM make_dt_interval(n, h, mi, s)), date_part('HOUR', make_dt_interval(n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractansiintervalminutes)
SELECT n, extract(MINUTE FROM make_dt_interval(n, h, mi, s)), date_part('MINUTE', make_dt_interval(n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractansiintervalseconds)
SELECT n, extract(SECOND FROM make_dt_interval(n, h, mi, s)), date_part('SECOND', make_dt_interval(n, h, mi, s))
FROM test_extract_interval

-- calendar interval
query expect_dispatch(extractintervalyears)
SELECT n, extract(YEAR FROM make_interval(n, mo, 0, n, h, mi, s)), date_part('YEAR', make_interval(n, mo, 0, n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractintervalmonths)
SELECT n, extract(MONTH FROM make_interval(n, mo, 0, n, h, mi, s)), date_part('MONTH', make_interval(n, mo, 0, n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractintervaldays)
SELECT n, extract(DAY FROM make_interval(n, mo, 0, n, h, mi, s)), date_part('DAY', make_interval(n, mo, 0, n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractintervalhours)
SELECT n, extract(HOUR FROM make_interval(n, mo, 0, n, h, mi, s)), date_part('HOUR', make_interval(n, mo, 0, n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractintervalminutes)
SELECT n, extract(MINUTE FROM make_interval(n, mo, 0, n, h, mi, s)), date_part('MINUTE', make_interval(n, mo, 0, n, h, mi, s))
FROM test_extract_interval

query expect_dispatch(extractintervalseconds)
SELECT n, extract(SECOND FROM make_interval(n, mo, 0, n, h, mi, s)), date_part('SECOND', make_interval(n, mo, 0, n, h, mi, s))
FROM test_extract_interval

-- literal interval input
query expect_dispatch(extractansiintervalyears,extractansiintervalmonths)
SELECT
  extract(YEAR FROM INTERVAL '1-2' YEAR TO MONTH),
  extract(MONTH FROM INTERVAL '-1-2' YEAR TO MONTH),
  date_part('YEAR', CAST(NULL AS INTERVAL YEAR TO MONTH))

query expect_dispatch(extractansiintervaldays,extractansiintervalhours,extractansiintervalminutes,extractansiintervalseconds)
SELECT
  extract(DAY FROM INTERVAL '1 02:03:04.5' DAY TO SECOND),
  extract(HOUR FROM INTERVAL '-1 02:03:04.5' DAY TO SECOND),
  extract(MINUTE FROM INTERVAL '1 02:03:04.5' DAY TO SECOND),
  extract(SECOND FROM INTERVAL '-1 02:03:04.5' DAY TO SECOND),
  date_part('SECOND', CAST(NULL AS INTERVAL DAY TO SECOND))

-- Distinct fractional seconds avoid a shared cast(...) that would force a CSE dispatch fallback
query expect_dispatch(extractintervalyears,extractintervalmonths,extractintervaldays,extractintervalhours,extractintervalminutes,extractintervalseconds)
SELECT
  extract(YEAR FROM make_interval(1, 14, 0, 3, 4, 5, 6.1)),
  extract(MONTH FROM make_interval(1, 14, 0, 3, 4, 5, 6.2)),
  extract(DAY FROM make_interval(-1, 14, 0, -3, 4, 5, 6.3)),
  extract(HOUR FROM make_interval(1, 14, 0, 3, -4, 5, 6.4)),
  extract(MINUTE FROM make_interval(1, 14, 0, 3, 4, -5, 6.5)),
  extract(SECOND FROM make_interval(1, 14, 0, 3, 4, 5, -6.6)),
  date_part('DAY', CAST(NULL AS INTERVAL))

-- boundary values
query expect_dispatch(extractansiintervalyears,extractansiintervalmonths)
SELECT
  extract(YEAR FROM make_ym_interval(178956970, 7)),
  extract(MONTH FROM make_ym_interval(178956970, 7)),
  extract(YEAR FROM make_ym_interval(-178956970, -8)),
  extract(MONTH FROM make_ym_interval(-178956970, -8))

query expect_dispatch(extractansiintervaldays,extractansiintervalhours,extractansiintervalminutes,extractansiintervalseconds)
SELECT
  extract(DAY FROM make_dt_interval(106751991, 4, 0, 54.775801)),
  extract(HOUR FROM make_dt_interval(106751991, 4, 0, 54.775802)),
  extract(MINUTE FROM make_dt_interval(106751991, 4, 0, 54.775803)),
  extract(SECOND FROM make_dt_interval(106751991, 4, 0, 54.775807)),
  extract(DAY FROM make_dt_interval(-106751991, -4, 0, -54.775804)),
  extract(HOUR FROM make_dt_interval(-106751991, -4, 0, -54.775805)),
  extract(MINUTE FROM make_dt_interval(-106751991, -4, 0, -54.775806)),
  extract(SECOND FROM make_dt_interval(-106751991, -4, 0, -54.775808))

query expect_dispatch(extractintervalyears,extractintervalmonths,extractintervaldays)
SELECT
  extract(YEAR FROM make_interval(178956970, 7)),
  extract(MONTH FROM make_interval(-178956970, -8)),
  extract(DAY FROM make_interval(0, 0, 0, 2147483647)),
  extract(DAY FROM make_interval(0, 0, 0, -2147483648))

-- narrower ANSI interval types
query expect_dispatch(extractansiintervalyears,extractansiintervalmonths)
SELECT n, mo,
  extract(YEAR FROM CAST(n AS INTERVAL YEAR)),
  extract(MONTH FROM CAST(mo AS INTERVAL MONTH))
FROM test_extract_interval

query expect_dispatch(extractansiintervaldays,extractansiintervalhours,extractansiintervalminutes)
SELECT n, h, mi,
  extract(DAY FROM CAST(n AS INTERVAL DAY)),
  extract(HOUR FROM CAST(h AS INTERVAL HOUR)),
  extract(MINUTE FROM CAST(mi AS INTERVAL MINUTE))
FROM test_extract_interval

query expect_dispatch(extractansiintervalhours,extractansiintervalminutes,extractansiintervalseconds)
SELECT n, h, mi, s,
  extract(HOUR FROM CAST(make_dt_interval(0, h, mi, s) AS INTERVAL HOUR TO SECOND)),
  extract(MINUTE FROM CAST(make_dt_interval(0, h, mi, s) AS INTERVAL HOUR TO SECOND)),
  extract(SECOND FROM CAST(make_dt_interval(0, h, mi, s) AS INTERVAL MINUTE TO SECOND))
FROM test_extract_interval

-- date +/- DAY interval is rewritten to DateAdd(date, ExtractANSIIntervalDays(interval));
-- the interval is cast from an int because Comet's scan cannot read interval columns
statement
CREATE TABLE test_date_day_interval(d date, n int) USING parquet

statement
INSERT INTO test_date_day_interval VALUES
  (date'2024-01-31', 30),
  (date'2024-03-01', -1),
  (date'2023-12-31', 366),
  (date'2024-01-31', NULL),
  (NULL, 5)

query expect_dispatch(extractansiintervaldays)
SELECT d, n, d + CAST(n AS INTERVAL DAY), d - CAST(n AS INTERVAL DAY) FROM test_date_day_interval

-- literal DAY interval
query expect_dispatch(extractansiintervaldays)
SELECT d, d + INTERVAL '30' DAY, d - INTERVAL '30' DAY FROM test_date_day_interval

statement
CREATE TABLE test_date_diff_interval(d date, d1 date, d2 date) USING parquet

statement
INSERT INTO test_date_diff_interval VALUES
  (date'2024-01-31', date'2024-03-01', date'2024-01-01'),
  (date'2024-03-01', date'2023-12-25', date'2024-01-05'),
  (date'2024-02-29', date'2024-02-29', date'2024-02-29'),
  (NULL, date'2024-01-10', date'2024-01-01'),
  (date'2024-01-01', NULL, date'2024-01-01'),
  (date'2024-01-01', date'2024-01-01', NULL)

query expect_dispatch(extractansiintervaldays,subtractdates)
SELECT d, d1, d2, d + (d1 - d2), d - (d1 - d2) FROM test_date_diff_interval

-- a NULL date skips the DAY interval, so its out-of-range cast is never evaluated
statement
SET spark.sql.ansi.enabled=true

statement
CREATE TABLE test_date_day_overflow(d date, n int) USING parquet

statement
INSERT INTO test_date_day_overflow VALUES (NULL, 106751992), (date'2024-01-01', 1)

query expect_dispatch(extractansiintervaldays)
SELECT d + CAST(n AS INTERVAL DAY) FROM test_date_day_overflow

query expect_dispatch(extractansiintervaldays)
SELECT d - CAST(n AS INTERVAL DAY) FROM test_date_day_overflow

query expect_dispatch(extractansiintervaldays)
SELECT date_sub(d, extract(DAY FROM CAST(n AS INTERVAL DAY))) FROM test_date_day_overflow

query expect_fallback(requires Spark evaluation)
SELECT year(d) + extract(DAY FROM CAST(n AS INTERVAL DAY)) FROM test_date_day_overflow

query expect_fallback(requires Spark evaluation)
SELECT year(d) = extract(DAY FROM CAST(n AS INTERVAL DAY)) FROM test_date_day_overflow

-- Spark shares only n + 1 and still skips the cast on the NULL date
query expect_fallback(requires Spark evaluation)
SELECT n + 1, d + CAST(n + 1 AS INTERVAL DAY) FROM test_date_day_overflow

-- with both signs in one projection, Spark computes the shared interval for every row before
-- checking the date, so the NULL row still overflows
query expect_error_class(CAST_OVERFLOW)
SELECT d + CAST(n AS INTERVAL DAY), d - CAST(n AS INTERVAL DAY) FROM test_date_day_overflow

statement
SET spark.sql.subexpressionElimination.enabled=true

-- Spark computes the shared n * 24 for every row before make_ym_interval checks the NULL date,
-- so the NULL row still overflows
query expect_error(ARITHMETIC_OVERFLOW)
SELECT extract(YEAR FROM make_ym_interval(year(d), n * 24)),
  extract(MONTH FROM make_ym_interval(month(d), n * 24))
FROM test_date_day_overflow

statement
SET spark.sql.subexpressionElimination.enabled=false

-- without elimination Spark skips n * 24 on the NULL date too
query expect_dispatch(extractansiintervalyears,extractansiintervalmonths)
SELECT extract(YEAR FROM make_ym_interval(year(d), n * 24)),
  extract(MONTH FROM make_ym_interval(month(d), n * 24))
FROM test_date_day_overflow
