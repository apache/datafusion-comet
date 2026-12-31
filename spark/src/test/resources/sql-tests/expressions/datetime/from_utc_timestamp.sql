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

-- The result of from_utc_timestamp is a shift of the underlying microsecond
-- value, so it must not depend on the session timezone. Verify across two
-- representative session zones.
-- ConfigMatrix: spark.sql.session.timeZone=UTC,America/Los_Angeles
-- Spark 3.5 writes timestamps as INT96 and by default rejects those before 1900.
-- Config: spark.sql.parquet.int96RebaseModeInWrite=CORRECTED

statement
CREATE TABLE test_from_utc_timestamp(ts timestamp, tz string) USING parquet

-- Includes a summer and a winter row for the LA timezone so that both DST
-- branches are exercised. The third row uses a fixed-offset tz to match the
-- form Spark's own DateFunctionsSuite covers via CEST = +02:00.
statement
INSERT INTO test_from_utc_timestamp VALUES
  (timestamp('2015-07-24 00:00:00'), 'America/Los_Angeles'),
  (timestamp('2015-01-24 00:00:00'), 'America/Los_Angeles'),
  (timestamp('2024-06-15 10:30:45'), '+02:00'),
  (timestamp('2024-01-01 00:00:00'), 'Asia/Seoul'),
  (timestamp('1969-12-31 23:59:59'), 'UTC'),
  (timestamp('2024-06-15 10:30:45'), 'PST'),
  (timestamp('2024-06-15 10:30:45'), 'GMT+1'),
  (timestamp('2024-06-15 10:30:45'), 'SystemV/EST5EDT'),
  (NULL, 'UTC'),
  (NULL, 'Mars/Olympus'),
  (timestamp('2024-06-15 10:30:45'), NULL),
  (NULL, NULL)

statement
CREATE TABLE test_from_utc_timestamp_times(ts timestamp) USING parquet

-- Winter and summer instants across the 1970s, the 2007 change to US DST rules,
-- and the present, so that region aliases and the SystemV zones are compared
-- under each set of rules.
statement
INSERT INTO test_from_utc_timestamp_times VALUES
  (timestamp('1975-01-15 12:00:00')),
  (timestamp('1975-07-15 12:00:00')),
  (timestamp('2006-03-20 12:00:00')),
  (timestamp('2006-10-30 12:00:00')),
  (timestamp('2007-03-20 12:00:00')),
  (timestamp('2007-10-30 12:00:00')),
  (timestamp('2024-01-15 12:00:00')),
  (timestamp('2024-07-15 12:00:00'))

statement
CREATE TABLE test_from_utc_timestamp_zones(tz string) USING parquet

-- Every alias in java.time.ZoneId.SHORT_IDS
statement
INSERT INTO test_from_utc_timestamp_zones VALUES
  ('ACT'),
  ('AET'),
  ('AGT'),
  ('ART'),
  ('AST'),
  ('BET'),
  ('BST'),
  ('CAT'),
  ('CNT'),
  ('CST'),
  ('CTT'),
  ('EAT'),
  ('ECT'),
  ('IET'),
  ('IST'),
  ('JST'),
  ('MIT'),
  ('NET'),
  ('NST'),
  ('PLT'),
  ('PNT'),
  ('PRT'),
  ('PST'),
  ('SST'),
  ('VST'),
  ('EST'),
  ('MST'),
  ('HST')

-- Java's SystemV zones
statement
INSERT INTO test_from_utc_timestamp_zones VALUES
  ('SystemV/AST4'),
  ('SystemV/EST5'),
  ('SystemV/CST6'),
  ('SystemV/MST7'),
  ('SystemV/PST8'),
  ('SystemV/YST9'),
  ('SystemV/HST10'),
  ('SystemV/AST4ADT'),
  ('SystemV/EST5EDT'),
  ('SystemV/CST6CDT'),
  ('SystemV/MST7MDT'),
  ('SystemV/PST8PDT'),
  ('SystemV/YST9YDT')

-- UTC, GMT and UT with and without an offset, and the offset spellings Spark
-- normalizes (single-digit hours and minutes, no colon, seconds)
statement
INSERT INTO test_from_utc_timestamp_zones VALUES
  ('Z'),
  ('UTC'),
  ('GMT'),
  ('UT'),
  ('GMT+1'),
  ('GMT-8'),
  ('UTC+1'),
  ('UTC-5:30'),
  ('UT+08:00'),
  ('GMT+5:3'),
  ('+1:2'),
  ('+1'),
  ('-01'),
  ('+0130'),
  ('-013045'),
  ('+1:30:45'),
  ('UTC+18:00'),
  ('GMT0'),
  ('Etc/GMT-1')

-- column timestamp, literal IANA timezone
query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'America/Los_Angeles') FROM test_from_utc_timestamp

query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'Asia/Seoul') FROM test_from_utc_timestamp

query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'UTC') FROM test_from_utc_timestamp

-- column timestamp, literal fixed-offset timezone
query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, '+02:00') FROM test_from_utc_timestamp

-- column timestamp, literal legacy timezone forms
query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'PST'), from_utc_timestamp(ts, 'EST'), from_utc_timestamp(ts, 'GMT+1'), from_utc_timestamp(ts, 'UTC-5:30') FROM test_from_utc_timestamp

query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'Z'), from_utc_timestamp(ts, 'UT'), from_utc_timestamp(ts, 'SystemV/PST8PDT'), from_utc_timestamp(ts, '+1:2') FROM test_from_utc_timestamp

-- column timestamp, column timezone. The invalid zone is on a NULL timestamp,
-- which Spark does not parse.
query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, tz) FROM test_from_utc_timestamp

-- every short ID, SystemV zone and offset spelling, as a column
statement
CREATE TABLE test_from_utc_timestamp_pairs USING parquet AS
SELECT ts, tz FROM test_from_utc_timestamp_times CROSS JOIN test_from_utc_timestamp_zones

query expect_native(from_utc_timestamp)
SELECT ts, tz, from_utc_timestamp(ts, tz) FROM test_from_utc_timestamp_pairs

-- One second before and at each daylight saving time change. The literals carry an explicit UTC
-- offset so that the instants do not depend on the session time zone. Java's SystemV zones have
-- exceptional dates in 1974 and 1975, and otherwise change on the last Sundays of April and October.
statement
CREATE TABLE test_from_utc_timestamp_transitions(ts timestamp, tz string) USING parquet

statement
INSERT INTO test_from_utc_timestamp_transitions VALUES
  (timestamp('2024-03-10 09:59:59Z'), 'America/Los_Angeles'),
  (timestamp('2024-03-10 10:00:00Z'), 'America/Los_Angeles'),
  (timestamp('2024-11-03 08:59:59Z'), 'America/Los_Angeles'),
  (timestamp('2024-11-03 09:00:00Z'), 'America/Los_Angeles'),
  (timestamp('2024-03-10 09:59:59Z'), 'PST'),
  (timestamp('2024-03-10 10:00:00Z'), 'PST'),
  (timestamp('2024-03-31 00:59:59Z'), 'Europe/Paris'),
  (timestamp('2024-03-31 01:00:00Z'), 'Europe/Paris'),
  (timestamp('1974-01-06 06:59:59Z'), 'SystemV/EST5EDT'),
  (timestamp('1974-01-06 07:00:00Z'), 'SystemV/EST5EDT'),
  (timestamp('1974-11-24 05:59:59Z'), 'SystemV/EST5EDT'),
  (timestamp('1974-11-24 06:00:00Z'), 'SystemV/EST5EDT'),
  (timestamp('1975-02-23 06:59:59Z'), 'SystemV/EST5EDT'),
  (timestamp('1975-02-23 07:00:00Z'), 'SystemV/EST5EDT'),
  (timestamp('1975-10-26 05:59:59Z'), 'SystemV/EST5EDT'),
  (timestamp('1975-10-26 06:00:00Z'), 'SystemV/EST5EDT'),
  (timestamp('2024-04-28 06:59:59Z'), 'SystemV/EST5EDT'),
  (timestamp('2024-04-28 07:00:00Z'), 'SystemV/EST5EDT'),
  (timestamp('2024-10-27 05:59:59Z'), 'SystemV/EST5EDT'),
  (timestamp('2024-10-27 06:00:00Z'), 'SystemV/EST5EDT'),
  (timestamp('2024-04-28 09:59:59Z'), 'SystemV/PST8PDT'),
  (timestamp('2024-04-28 10:00:00Z'), 'SystemV/PST8PDT')

query expect_native(from_utc_timestamp)
SELECT ts, tz, from_utc_timestamp(ts, tz) FROM test_from_utc_timestamp_transitions

-- Local mean time, whose offsets have seconds, before zones adopted standard time
statement
CREATE TABLE test_from_utc_timestamp_lmt(ts timestamp, tz string) USING parquet

statement
INSERT INTO test_from_utc_timestamp_lmt VALUES
  (timestamp('1800-01-01 00:00:00Z'), 'America/Los_Angeles'),
  (timestamp('1883-11-17 00:00:00Z'), 'America/Los_Angeles'),
  (timestamp('1883-11-19 00:00:00Z'), 'America/Los_Angeles'),
  (timestamp('1800-01-01 00:00:00Z'), 'Europe/Paris'),
  (timestamp('1883-11-17 00:00:00Z'), 'Europe/Paris'),
  (timestamp('1800-01-01 00:00:00Z'), 'Asia/Kolkata'),
  (timestamp('1800-01-01 00:00:00Z'), 'SystemV/PST8PDT')

query expect_native(from_utc_timestamp)
SELECT ts, tz, from_utc_timestamp(ts, tz) FROM test_from_utc_timestamp_lmt

-- TIMESTAMP_NTZ input, which Spark casts to TIMESTAMP in the session time zone first
statement
CREATE TABLE test_from_utc_timestamp_ntz(ts timestamp_ntz) USING parquet

statement
INSERT INTO test_from_utc_timestamp_ntz VALUES
  (timestamp_ntz'2024-01-15 12:00:00'),
  (timestamp_ntz'2024-07-15 12:00:00'),
  (NULL)

query expect_native(from_utc_timestamp)
SELECT ts, from_utc_timestamp(ts, 'America/Los_Angeles'), from_utc_timestamp(ts, 'GMT+1') FROM test_from_utc_timestamp_ntz

-- literal timestamp, column timezone
query expect_native(from_utc_timestamp)
SELECT tz, from_utc_timestamp(timestamp('2024-07-15 12:00:00'), tz) FROM test_from_utc_timestamp_zones

-- chrono-tz stops applying DST after 2099, while Spark keeps applying the zone's
-- last rules. Summer rows after 2099 are therefore an hour off for region zones
-- that observe DST, and match for fixed offsets and the SystemV zones.
statement
CREATE TABLE test_from_utc_timestamp_future(ts timestamp) USING parquet

statement
INSERT INTO test_from_utc_timestamp_future VALUES
  (timestamp('2099-07-01 12:00:00')),
  (timestamp('2100-07-01 12:00:00')),
  (timestamp('2150-01-01 12:00:00')),
  (timestamp('2150-07-01 12:00:00')),
  (timestamp('9999-07-01 12:00:00'))

query expect_native(from_utc_timestamp)
SELECT ts, from_utc_timestamp(ts, '+02:00'), from_utc_timestamp(ts, 'EST'),
  from_utc_timestamp(ts, 'SystemV/PST8PDT') FROM test_from_utc_timestamp_future

query ignore(https://github.com/apache/datafusion-comet/issues/6816)
SELECT ts, from_utc_timestamp(ts, 'America/Los_Angeles'), from_utc_timestamp(ts, 'PST'),
  from_utc_timestamp(ts, 'Europe/Paris') FROM test_from_utc_timestamp_future

-- literal arguments
query
SELECT from_utc_timestamp(timestamp('2017-07-14 02:40:00'), 'Etc/GMT-1')

query
SELECT from_utc_timestamp(timestamp('2016-08-31 00:00:00'), 'Asia/Seoul')

-- null handling
query
SELECT from_utc_timestamp(NULL, 'UTC'), from_utc_timestamp(timestamp('2024-01-01 00:00:00'), NULL), from_utc_timestamp(NULL, NULL)

statement
CREATE TABLE test_from_utc_timestamp_invalid(ts timestamp, tz string) USING parquet

statement
INSERT INTO test_from_utc_timestamp_invalid VALUES
  (timestamp('2024-01-01 00:00:00'), 'Mars/Olympus'),
  (timestamp('2024-01-01 00:00:00'), 'ROC')

-- timezone column values that Spark rejects, on non-NULL timestamps
query expect_error(Mars/Olympus)
SELECT from_utc_timestamp(ts, tz) FROM test_from_utc_timestamp_invalid WHERE tz = 'Mars/Olympus'

query expect_error(ROC)
SELECT from_utc_timestamp(ts, tz) FROM test_from_utc_timestamp_invalid WHERE tz = 'ROC'
