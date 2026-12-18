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

-- RANGE frames with a day-time interval offset of a day or more over a TIMESTAMP ORDER BY, in
-- session time zones that are a fixed offset from UTC. Spark adds the whole days of the offset as
-- calendar days in the session time zone, which are 24 hours long in such a zone, so the exact
-- duration that the Comet frame adds gives the same bound. `GMT+3` is a region-prefixed offset
-- and Java maps the short id `EST` to -05:00, so both are fixed offsets by their rules. The fixture
-- includes timestamps before 1970 and before 1900.

-- ConfigMatrix: spark.sql.session.timeZone=UTC,Etc/UTC,+05:30,Etc/GMT-3,GMT+3,EST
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

-- Offsets of a day or more, and frames with one bound under a day and the other a day or
-- more, in each null ordering
query
SELECT k, ts, v,
  COUNT(*) OVER w1 AS c1, SUM(v) OVER w2 AS s2, SUM(v) OVER w3 AS s3, COUNT(*) OVER w4 AS c4,
  SUM(v) OVER w5 AS s5, COUNT(*) OVER w6 AS c6, SUM(v) OVER w7 AS s7, COUNT(*) OVER w8 AS c8
FROM ts_window
WINDOW
  w1 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW),
  w2 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '24' HOUR FOLLOWING),
  w3 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '12' HOUR FOLLOWING),
  w4 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '2 06:30:00' DAY TO SECOND FOLLOWING),
  w5 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '3 12:00:00' DAY TO SECOND FOLLOWING),
  w6 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '48' HOUR FOLLOWING),
  w7 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN INTERVAL '0 01:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '1 00:00:00' DAY TO SECOND FOLLOWING),
  w8 AS (PARTITION BY k ORDER BY ts ASC NULLS FIRST
    RANGE BETWEEN INTERVAL '1 00:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '0 23:59:59' DAY TO SECOND FOLLOWING)

query
SELECT k, ts, v,
  COUNT(*) OVER w1 AS c1, SUM(v) OVER w2 AS s2, SUM(v) OVER w3 AS s3, COUNT(*) OVER w4 AS c4,
  SUM(v) OVER w5 AS s5, COUNT(*) OVER w6 AS c6, SUM(v) OVER w7 AS s7, COUNT(*) OVER w8 AS c8
FROM ts_window
WINDOW
  w1 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW),
  w2 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '24' HOUR FOLLOWING),
  w3 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '12' HOUR FOLLOWING),
  w4 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '2 06:30:00' DAY TO SECOND FOLLOWING),
  w5 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '3 12:00:00' DAY TO SECOND FOLLOWING),
  w6 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '48' HOUR FOLLOWING),
  w7 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN INTERVAL '0 01:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '1 00:00:00' DAY TO SECOND FOLLOWING),
  w8 AS (PARTITION BY k ORDER BY ts ASC NULLS LAST
    RANGE BETWEEN INTERVAL '1 00:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '0 23:59:59' DAY TO SECOND FOLLOWING)

query
SELECT k, ts, v,
  COUNT(*) OVER w1 AS c1, SUM(v) OVER w2 AS s2, SUM(v) OVER w3 AS s3, COUNT(*) OVER w4 AS c4,
  SUM(v) OVER w5 AS s5, COUNT(*) OVER w6 AS c6, SUM(v) OVER w7 AS s7, COUNT(*) OVER w8 AS c8
FROM ts_window
WINDOW
  w1 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW),
  w2 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '24' HOUR FOLLOWING),
  w3 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '12' HOUR FOLLOWING),
  w4 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '2 06:30:00' DAY TO SECOND FOLLOWING),
  w5 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '3 12:00:00' DAY TO SECOND FOLLOWING),
  w6 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '48' HOUR FOLLOWING),
  w7 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN INTERVAL '0 01:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '1 00:00:00' DAY TO SECOND FOLLOWING),
  w8 AS (PARTITION BY k ORDER BY ts DESC NULLS FIRST
    RANGE BETWEEN INTERVAL '1 00:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '0 23:59:59' DAY TO SECOND FOLLOWING)

query
SELECT k, ts, v,
  COUNT(*) OVER w1 AS c1, SUM(v) OVER w2 AS s2, SUM(v) OVER w3 AS s3, COUNT(*) OVER w4 AS c4,
  SUM(v) OVER w5 AS s5, COUNT(*) OVER w6 AS c6, SUM(v) OVER w7 AS s7, COUNT(*) OVER w8 AS c8
FROM ts_window
WINDOW
  w1 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW),
  w2 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '24' HOUR FOLLOWING),
  w3 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN INTERVAL '36' HOUR PRECEDING AND INTERVAL '12' HOUR FOLLOWING),
  w4 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '2 06:30:00' DAY TO SECOND FOLLOWING),
  w5 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN CURRENT ROW AND INTERVAL '3 12:00:00' DAY TO SECOND FOLLOWING),
  w6 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '48' HOUR FOLLOWING),
  w7 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN INTERVAL '0 01:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '1 00:00:00' DAY TO SECOND FOLLOWING),
  w8 AS (PARTITION BY k ORDER BY ts DESC NULLS LAST
    RANGE BETWEEN INTERVAL '1 00:00:00' DAY TO SECOND PRECEDING
      AND INTERVAL '0 23:59:59' DAY TO SECOND FOLLOWING)

-- Both interval bounds on the same side keep falling back: the lower bound is serialized only as
-- PRECEDING and the upper bound only as FOLLOWING
query expect_fallback(Unsupported RANGE frame upper offset)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts
  RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND INTERVAL '1' DAY PRECEDING) AS s
FROM ts_window

query expect_fallback(Unsupported RANGE frame lower offset)
SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts
  RANGE BETWEEN INTERVAL '1' DAY FOLLOWING AND UNBOUNDED FOLLOWING) AS s
FROM ts_window
