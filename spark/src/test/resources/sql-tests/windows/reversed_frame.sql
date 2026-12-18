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

-- Window frames whose lower bound lies after their upper bound, and RANGE frames with a
-- non-finite offset. Spark accepts a reversed frame when one bound is CURRENT ROW and evaluates
-- every frame as empty. For a ROWS offset of 2 or more DataFusion computes a range whose start is
-- past its end and its sliding accumulator failed the task or returned wrong values, so these fall
-- back; an offset of 1 gives an empty range natively, as in Spark. A NaN RANGE offset, or an
-- infinite one applied to an infinite key, gives a NaN bound that the native range search does
-- not compare the way Spark does.

-- Spark only takes a folded literal as a ROWS offset
-- ConstantFolding: enabled
-- Config: spark.sql.session.timeZone=UTC

statement
CREATE TABLE reversed_frame(id INT, p INT, i INT, d DATE, ts TIMESTAMP) USING parquet

statement
INSERT INTO reversed_frame VALUES
  (1, 1, 1, DATE '2025-01-01', TIMESTAMP '2025-01-01 00:00:00'),
  (2, 1, 2, DATE '2025-01-02', TIMESTAMP '2025-01-02 00:00:00'),
  (3, 1, 2, DATE '2025-01-02', TIMESTAMP '2025-01-02 00:00:00'),
  (4, 1, 4, DATE '2025-01-04', TIMESTAMP '2025-01-04 00:00:00'),
  (5, 1, NULL, NULL, NULL),
  (6, 2, 1, DATE '2025-01-01', TIMESTAMP '2025-01-01 00:00:00'),
  (7, 2, 3, DATE '2025-01-03', TIMESTAMP '2025-01-03 00:00:00'),
  (8, 2, NULL, NULL, NULL)

statement
CREATE TABLE non_finite_frame(id INT, x DOUBLE) USING parquet

statement
INSERT INTO non_finite_frame VALUES
  (1, CAST('-Infinity' AS DOUBLE)), (2, -1.0), (3, 0.0), (4, 1.0), (5, 1.0),
  (6, CAST('Infinity' AS DOUBLE)), (7, NULL)

-- ROWS, offset of 2 or more: count 0 and NULL for the rest in Spark
query expect_fallback(after upper bound CURRENT ROW is not supported)
SELECT id,
  COUNT(*) OVER w AS c, SUM(id) OVER w AS s, AVG(id) OVER w AS a, MIN(id) OVER w AS mn,
  MAX(id) OVER w AS mx, FIRST_VALUE(id) OVER w AS fv, LAST_VALUE(id) OVER w AS lv
FROM reversed_frame
WINDOW w AS (PARTITION BY p ORDER BY i ROWS BETWEEN 2 FOLLOWING AND CURRENT ROW)

query expect_fallback(after upper bound 2 PRECEDING is not supported)
SELECT id,
  COUNT(*) OVER w AS c, SUM(id) OVER w AS s, AVG(id) OVER w AS a, MIN(id) OVER w AS mn,
  MAX(id) OVER w AS mx, FIRST_VALUE(id) OVER w AS fv, LAST_VALUE(id) OVER w AS lv
FROM reversed_frame
WINDOW w AS (PARTITION BY p ORDER BY i ROWS BETWEEN CURRENT ROW AND 2 PRECEDING)

query expect_fallback(after upper bound CURRENT ROW is not supported)
SELECT id, COUNT(*) OVER (ORDER BY i DESC ROWS BETWEEN 3 FOLLOWING AND CURRENT ROW) AS c,
  SUM(id) OVER (ORDER BY i DESC ROWS BETWEEN 3 FOLLOWING AND CURRENT ROW) AS s
FROM reversed_frame

query expect_fallback(after upper bound 2 PRECEDING is not supported)
SELECT id, COUNT(*) OVER (ORDER BY i DESC ROWS BETWEEN CURRENT ROW AND 2 PRECEDING) AS c,
  SUM(id) OVER (ORDER BY i DESC ROWS BETWEEN CURRENT ROW AND 2 PRECEDING) AS s
FROM reversed_frame

-- ROWS, offset of 1 or 0: empty or one-row frames, native
query
SELECT id,
  COUNT(*) OVER w AS c, SUM(id) OVER w AS s, AVG(id) OVER w AS a, MIN(id) OVER w AS mn,
  MAX(id) OVER w AS mx, FIRST_VALUE(id) OVER w AS fv, LAST_VALUE(id) OVER w AS lv
FROM reversed_frame
WINDOW w AS (PARTITION BY p ORDER BY i, id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW)

query
SELECT id,
  COUNT(*) OVER w AS c, SUM(id) OVER w AS s, AVG(id) OVER w AS a, MIN(id) OVER w AS mn,
  MAX(id) OVER w AS mx, FIRST_VALUE(id) OVER w AS fv, LAST_VALUE(id) OVER w AS lv
FROM reversed_frame
WINDOW w AS (PARTITION BY p ORDER BY i DESC, id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING)

query
SELECT id, COUNT(*) OVER (ORDER BY i, id ROWS BETWEEN 0 FOLLOWING AND CURRENT ROW) AS c
FROM reversed_frame

-- RANGE in this order is rejected when the offset is serialized
query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER (PARTITION BY p ORDER BY i RANGE BETWEEN 2 FOLLOWING AND CURRENT ROW) AS c
FROM reversed_frame

query expect_fallback(Unsupported RANGE frame upper offset)
SELECT id, COUNT(*) OVER (ORDER BY i DESC RANGE BETWEEN CURRENT ROW AND 2 PRECEDING) AS c
FROM reversed_frame

query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER (ORDER BY d RANGE BETWEEN 1 FOLLOWING AND CURRENT ROW) AS c
FROM reversed_frame

query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id,
  COUNT(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1' DAY FOLLOWING AND CURRENT ROW) AS c
FROM reversed_frame

query expect_fallback(Unsupported RANGE frame upper offset)
SELECT id,
  COUNT(*) OVER (ORDER BY ts DESC RANGE BETWEEN CURRENT ROW AND INTERVAL '36' HOUR PRECEDING) AS c
FROM reversed_frame

-- an interval offset of 0 is the current row's peers, native
query
SELECT id,
  COUNT(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '0' DAY PRECEDING AND CURRENT ROW) AS c,
  COUNT(*) OVER (ORDER BY ts DESC RANGE BETWEEN CURRENT ROW AND INTERVAL '0' HOUR FOLLOWING) AS c2
FROM reversed_frame

query
SELECT id, COUNT(*) OVER (ORDER BY i RANGE BETWEEN 0 FOLLOWING AND CURRENT ROW) AS c,
  COUNT(*) OVER (ORDER BY i RANGE BETWEEN CURRENT ROW AND 0 PRECEDING) AS c2
FROM reversed_frame

-- RANGE with a NaN offset, both sort directions
query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x RANGE BETWEEN CAST('NaN' AS DOUBLE) PRECEDING AND CURRENT ROW)

query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x DESC RANGE BETWEEN CAST('NaN' AS DOUBLE) PRECEDING AND CURRENT ROW)

query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x RANGE BETWEEN CAST('NaN' AS DOUBLE) FOLLOWING AND CURRENT ROW)

query expect_fallback(Unsupported RANGE frame upper offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x DESC RANGE BETWEEN 1 PRECEDING AND CAST('NaN' AS DOUBLE) FOLLOWING)

-- RANGE with an infinite offset over infinite keys (Infinity - Infinity is NaN)
query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x RANGE BETWEEN CAST('Infinity' AS DOUBLE) PRECEDING AND CURRENT ROW)

query expect_fallback(Unsupported RANGE frame upper offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x DESC RANGE BETWEEN CURRENT ROW AND CAST('Infinity' AS DOUBLE) FOLLOWING)

query expect_fallback(Unsupported RANGE frame lower offset)
SELECT id, COUNT(*) OVER w AS c, SUM(id) OVER w AS s
FROM non_finite_frame
WINDOW w AS (ORDER BY x RANGE BETWEEN CAST('-Infinity' AS DOUBLE) FOLLOWING AND CURRENT ROW)
