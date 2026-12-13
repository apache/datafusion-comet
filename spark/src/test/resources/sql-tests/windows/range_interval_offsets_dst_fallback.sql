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

-- RANGE frames with a day-time interval offset of a day or more over a TIMESTAMP ORDER BY fall back
-- when the session time zone is not a fixed offset from UTC. Spark adds the whole days of the
-- offset as calendar days in the session time zone, so across a daylight saving transition a
-- 24-hour frame covers 23 or 25 hours, while the Comet frame would add an exact duration.
-- Asia/Kolkata has had no transition since 1945, but its rules are not a fixed offset, so it falls
-- back as well. A frame with one bound under a day and the other a day or more falls back for the
-- longer bound. Offsets shorter than a day run in Comet in these zones
-- (range_interval_offsets.sql).
--
-- For example, in America/New_York, `RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW`
-- over hourly rows covers 23 real hours for a row just after the spring-forward transition
-- (2025-03-09 07:00 UTC), one row fewer than the exact `86400 PRECEDING` over the epoch seconds,
-- and 25 real hours just after the fall-back one (2025-11-02 06:00 UTC), one row more. On a day
-- without a transition the two frames agree.

-- ConfigMatrix: spark.sql.session.timeZone=America/Los_Angeles,America/New_York,Asia/Kolkata
-- Config: spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS
-- Spark 3.5 refuses to write timestamps before 1900 without this
-- Config: spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED

-- Hourly timestamps over four days, in two partitions, around the 2025 daylight saving
-- transitions of America/New_York and America/Los_Angeles (March 9, November 2) and Europe/Riga
-- (March 30, October 26), around the 1969 fall-back transition of America/Los_Angeles, across the
-- epoch, and around 1883-11-18, when the US zones left local mean time. `v` is the hour of the
-- segment, twice, plus 192 per segment. `ts_ntz` is the UTC wall time of `ts`. A few timestamps
-- are duplicated and a few are NULL.
statement
CREATE TABLE ts_window(k INT, ts TIMESTAMP, ts_ntz TIMESTAMP_NTZ, v BIGINT) USING parquet

statement
INSERT INTO ts_window
SELECT CAST(id % 2 AS INT), timestamp_seconds(seg_start + (id DIV 2) * 3600),
  TIMESTAMP_NTZ '1970-01-01 00:00:00' + (seg_start + (id DIV 2) * 3600) * INTERVAL '1' SECOND,
  id + 192 * seg
FROM range(0, 192)
LATERAL VIEW posexplode(array(-2717884800L, -5961600L, -172800L, 1741305600L, 1743120000L,
  1761264000L, 1761868800L)) segments AS seg, seg_start

statement
INSERT INTO ts_window SELECT k, ts, ts_ntz, v + 10000 FROM ts_window WHERE v % 50 = 0

statement
INSERT INTO ts_window SELECT CAST(id % 2 AS INT), NULL, NULL, 20000 + id FROM range(0, 4)

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts ASC
  RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts ASC
  RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts ASC
  RANGE BETWEEN CURRENT ROW AND INTERVAL '1 00:00:00.000001' DAY TO SECOND FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts ASC
  RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '48' HOUR FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts ASC
  RANGE BETWEEN INTERVAL '0 01:00:00' DAY TO SECOND PRECEDING
    AND INTERVAL '1 00:00:00' DAY TO SECOND FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts ASC
  RANGE BETWEEN INTERVAL '1 00:00:00' DAY TO SECOND PRECEDING
    AND INTERVAL '0 23:59:59' DAY TO SECOND FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts DESC
  RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts DESC
  RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts DESC
  RANGE BETWEEN CURRENT ROW AND INTERVAL '1 00:00:00.000001' DAY TO SECOND FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts DESC
  RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '48' HOUR FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts DESC
  RANGE BETWEEN INTERVAL '0 01:00:00' DAY TO SECOND PRECEDING
    AND INTERVAL '1 00:00:00' DAY TO SECOND FOLLOWING) AS s
FROM ts_window

query expect_fallback(with a day-time interval offset of a day or more is not supported when the session time zone)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts DESC
  RANGE BETWEEN INTERVAL '1 00:00:00' DAY TO SECOND PRECEDING
    AND INTERVAL '0 23:59:59' DAY TO SECOND FOLLOWING) AS s
FROM ts_window
