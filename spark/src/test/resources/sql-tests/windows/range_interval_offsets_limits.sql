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

-- The largest day-time interval RANGE offset over a TIMESTAMP or TIMESTAMP_NTZ ORDER BY that runs
-- in Comet. 103819093 days is the largest whole number of days under 8969969671254775808
-- microseconds, the largest offset that cannot overflow a Long for a timestamp in Spark's
-- supported range in any session time zone, so no bound overflows, even at 9999-12-31 in -18:00,
-- the westernmost zone offset, and both engines put it beyond every row of the partition. The
-- TIMESTAMP literals are local times in the session time zone, so in -18:00 the last one is 18
-- hours later than in UTC. range_interval_offsets_overflow.sql has the first offset above the
-- limit.

-- ConfigMatrix: spark.sql.session.timeZone=UTC,-18:00
-- Config: spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS
-- Config: spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED

statement
CREATE TABLE ts_edge(ts TIMESTAMP, ts_ntz TIMESTAMP_NTZ) USING parquet

statement
INSERT INTO ts_edge
SELECT ts, CAST(ts AS TIMESTAMP_NTZ)
FROM VALUES (TIMESTAMP '0001-01-01 00:00:00'), (TIMESTAMP '1970-01-01 00:00:00'),
  (TIMESTAMP '2024-01-05 12:00:00'), (TIMESTAMP '9999-12-31 23:59:59.999999') AS t(ts)

query
SELECT ts, COUNT(*) OVER w1 AS c1, COUNT(*) OVER w2 AS c2, COUNT(*) OVER w3 AS c3
FROM ts_edge
WINDOW
  w1 AS (ORDER BY ts ASC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND CURRENT ROW),
  w2 AS (ORDER BY ts ASC
    RANGE BETWEEN CURRENT ROW AND INTERVAL '103819093' DAY FOLLOWING),
  w3 AS (ORDER BY ts ASC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND INTERVAL '103819093' DAY FOLLOWING)

query
SELECT ts, COUNT(*) OVER w1 AS c1, COUNT(*) OVER w2 AS c2, COUNT(*) OVER w3 AS c3
FROM ts_edge
WINDOW
  w1 AS (ORDER BY ts DESC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND CURRENT ROW),
  w2 AS (ORDER BY ts DESC
    RANGE BETWEEN CURRENT ROW AND INTERVAL '103819093' DAY FOLLOWING),
  w3 AS (ORDER BY ts DESC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND INTERVAL '103819093' DAY FOLLOWING)

query
SELECT ts_ntz, COUNT(*) OVER w1 AS c1, COUNT(*) OVER w2 AS c2, COUNT(*) OVER w3 AS c3
FROM ts_edge
WINDOW
  w1 AS (ORDER BY ts_ntz ASC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND CURRENT ROW),
  w2 AS (ORDER BY ts_ntz ASC
    RANGE BETWEEN CURRENT ROW AND INTERVAL '103819093' DAY FOLLOWING),
  w3 AS (ORDER BY ts_ntz ASC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND INTERVAL '103819093' DAY FOLLOWING)

query
SELECT ts_ntz, COUNT(*) OVER w1 AS c1, COUNT(*) OVER w2 AS c2, COUNT(*) OVER w3 AS c3
FROM ts_edge
WINDOW
  w1 AS (ORDER BY ts_ntz DESC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND CURRENT ROW),
  w2 AS (ORDER BY ts_ntz DESC
    RANGE BETWEEN CURRENT ROW AND INTERVAL '103819093' DAY FOLLOWING),
  w3 AS (ORDER BY ts_ntz DESC
    RANGE BETWEEN INTERVAL '103819093' DAY PRECEDING AND INTERVAL '103819093' DAY FOLLOWING)
