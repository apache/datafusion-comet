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

-- A day-time interval RANGE offset above 8969969671254775808 microseconds over a TIMESTAMP ORDER BY
-- falls back in any session time zone: Spark raises an error when the bound overflows a Long, while
-- the Comet frame would take the partition edge. In a zone west of UTC, TIMESTAMP
-- '9999-12-31 23:59:59.999999' is later than in UTC, so 103819094 days after it overflows and
-- Spark raises the error. Each row has its own partition, so Spark evaluates the bound of that row.

-- ConfigMatrix: spark.sql.session.timeZone=-08:00,-18:00
-- Config: spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS
-- Config: spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED

statement
CREATE TABLE ts_west(ts TIMESTAMP, us BIGINT) USING parquet

statement
INSERT INTO ts_west
SELECT ts, unix_micros(ts)
FROM VALUES (TIMESTAMP '9999-12-31 23:59:59.999999'), (TIMESTAMP '2025-01-01 00:00:00') AS t(ts)

query expect_error(overflow)
SELECT us, COUNT(*) OVER (PARTITION BY us ORDER BY ts
  RANGE BETWEEN CURRENT ROW AND INTERVAL '103819094' DAY FOLLOWING) AS c
FROM ts_west

query expect_fallback(RANGE frame on TIMESTAMP ORDER BY with an offset above 8969969671254775808 microseconds is not supported)
SELECT us, COUNT(*) OVER (PARTITION BY us ORDER BY ts
  RANGE BETWEEN INTERVAL '103819094' DAY PRECEDING AND CURRENT ROW) AS c
FROM ts_west

-- The guard is the same for TIMESTAMP_NTZ, whose bound no session time zone moves.
statement
CREATE TABLE ts_ntz_edge(ts_ntz TIMESTAMP_NTZ, id INT) USING parquet

statement
INSERT INTO ts_ntz_edge VALUES
  (TIMESTAMP_NTZ '9999-12-31 23:59:59.999999', 1),
  (TIMESTAMP_NTZ '2025-01-01 00:00:00', 2)

query expect_fallback(RANGE frame on TIMESTAMP_NTZ ORDER BY with an offset above 8969969671254775808 microseconds is not supported)
SELECT id, COUNT(*) OVER (PARTITION BY id ORDER BY ts_ntz
  RANGE BETWEEN INTERVAL '103819094' DAY PRECEDING AND CURRENT ROW) AS c
FROM ts_ntz_edge
