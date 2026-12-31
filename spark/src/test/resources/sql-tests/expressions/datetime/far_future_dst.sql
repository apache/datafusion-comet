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

-- Spark keeps applying a zone's daylight saving rules in every future year, but the transition
-- table compiled into native code ends in 2099.
-- https://github.com/apache/datafusion-comet/issues/6816

-- ConfigMatrix: spark.sql.session.timeZone=America/Los_Angeles,Europe/Berlin,Australia/Sydney,Australia/Lord_Howe,Etc/UTC
-- Config: spark.comet.expression.TruncTimestamp.allowIncompatible=true
-- Config: spark.comet.expression.FromUTCTimestamp.allowIncompatible=true
-- Config: spark.comet.expression.ToUTCTimestamp.allowIncompatible=true
-- Config: spark.comet.expression.ConvertTimezone.allowIncompatible=true
-- Config: spark.comet.expression.FromUnixTime.allowIncompatible=true

statement
CREATE TABLE test_far_future_dst(ts timestamp, ntz timestamp_ntz, d date, s string, sec long) USING parquet

-- Winter and summer, then the hours on both sides of the 2100 and 2300 changes in each zone. 2099
-- is the last year in the table. 2262 is the last year whose nanoseconds fit in 64 bits.
statement
INSERT INTO test_far_future_dst
SELECT ts, to_timestamp_ntz(s), to_date(s), s, unix_timestamp(ts)
FROM (SELECT s, to_timestamp(s) AS ts FROM VALUES
  ('2099-07-01 12:34:56'), ('2099-12-31 23:59:59'),
  ('2100-01-01 00:00:00'), ('2100-07-01 12:34:56'), ('2100-12-01 12:34:56'),
  ('2100-03-14 01:30:00'), ('2100-03-14 02:30:00'), ('2100-03-14 03:30:00'),
  ('2100-11-07 00:30:00'), ('2100-11-07 01:30:00'), ('2100-11-07 02:30:00'),
  ('2100-03-28 01:30:00'), ('2100-03-28 02:30:00'), ('2100-03-28 03:30:00'),
  ('2100-10-31 01:30:00'), ('2100-10-31 02:30:00'), ('2100-10-31 03:30:00'),
  ('2100-04-04 01:30:00'), ('2100-04-04 02:30:00'), ('2100-04-04 03:30:00'),
  ('2100-10-03 01:30:00'), ('2100-10-03 02:30:00'), ('2100-10-03 03:30:00'),
  ('2262-07-01 12:34:56'), ('2300-01-01 12:34:56'), ('2300-07-01 12:34:56'),
  ('2300-03-11 02:30:00'), ('2300-11-04 01:30:00'), ('2300-11-05 12:34:56'),
  ('2300-03-25 02:30:00'), ('2300-10-28 02:30:00'), ('2300-10-29 12:34:56'),
  ('2300-04-01 02:30:00'), ('2300-10-07 02:30:00'), ('2300-10-08 12:34:56'),
  ('9999-01-01 12:34:56'), ('9999-07-01 12:34:56'), (NULL) AS t(s))

-- The second pass through the hour that repeats when clocks go back.
statement
INSERT INTO test_far_future_dst(ts) VALUES
  (TIMESTAMP'2100-11-07 09:30:00Z'), (TIMESTAMP'2300-11-04 09:30:00Z'),
  (TIMESTAMP'2100-10-31 01:30:00Z'), (TIMESTAMP'2300-10-28 01:30:00Z'),
  (TIMESTAMP'2100-04-03 16:30:00Z'), (TIMESTAMP'2300-03-31 16:30:00Z'),
  (TIMESTAMP'2100-04-03 15:15:00Z'), (TIMESTAMP'2300-03-31 15:15:00Z')

query expect_native(hour,minute,second,cast)
SELECT hour(ts), minute(ts), second(ts), CAST(ts AS STRING), CAST(ts AS DATE), CAST(ts AS TIMESTAMP_NTZ) FROM test_far_future_dst

query expect_native(cast)
SELECT CAST(ntz AS TIMESTAMP), CAST(d AS TIMESTAMP), CAST(s AS TIMESTAMP) FROM test_far_future_dst

query expect_native(cast)
SELECT CAST(concat(s, ' America/New_York') AS TIMESTAMP) FROM test_far_future_dst

query
SELECT unix_timestamp(d) FROM test_far_future_dst

query
SELECT to_json(named_struct('ts', ts)) FROM test_far_future_dst

query expect_native(date_trunc)
SELECT date_trunc('MINUTE', ts), date_trunc('HOUR', ts), date_trunc('DAY', ts), date_trunc('WEEK', ts) FROM test_far_future_dst

query expect_native(date_trunc)
SELECT date_trunc('MONTH', ts), date_trunc('QUARTER', ts), date_trunc('YEAR', ts) FROM test_far_future_dst

query expect_native(from_utc_timestamp)
SELECT from_utc_timestamp(ts, 'America/Santiago'), from_utc_timestamp(ts, 'Europe/London') FROM test_far_future_dst

-- Only rows away from a clock change. Within a few hours of one, datafusion-spark's
-- `to_utc_timestamp` picks the wrong offset in any year.
query expect_native(to_utc_timestamp)
SELECT to_utc_timestamp(ts, 'America/Santiago'), to_utc_timestamp(ts, 'Europe/London') FROM test_far_future_dst WHERE s LIKE '%-01 12:34:56'

query expect_native(convert_timezone)
SELECT convert_timezone('Australia/Sydney', 'America/New_York', ntz) FROM test_far_future_dst WHERE s LIKE '%-01 12:34:56'

query expect_native(from_unixtime)
SELECT from_unixtime(sec) FROM test_far_future_dst
