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

-- Spark 4.0 and later accept an INTERVAL DAY RANGE offset over a DATE ORDER BY and add its days
-- (Spark 3.5 rejects the frame during analysis). Only TIMESTAMP and TIMESTAMP_NTZ keys take a
-- day-time interval offset in Comet, so this falls back.

-- MinSparkVersion: 4.0

statement
CREATE TABLE date_window(k INT, d DATE, v BIGINT) USING parquet

statement
INSERT INTO date_window
SELECT CAST(id % 2 AS INT), date_add(DATE '2025-02-20', CAST(id DIV 2 AS INT)), id FROM range(0, 40)
UNION ALL SELECT 0, NULL, 100

query expect_fallback(RANGE frame on DATE ORDER BY with a day-time interval offset is not supported)
SELECT k, d, v, SUM(v) OVER (PARTITION BY k ORDER BY d
  RANGE BETWEEN INTERVAL '7' DAY PRECEDING AND CURRENT ROW) AS s
FROM date_window
