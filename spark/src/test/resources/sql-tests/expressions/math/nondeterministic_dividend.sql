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

-- Config: spark.sql.ansi.enabled=false
-- Config: spark.comet.batchSize=2

statement
CREATE TABLE dividends(id BIGINT, d BIGINT, d_dbl DOUBLE, d_dec DECIMAL(10, 2)) USING parquet

-- Single file so monotonically_increasing_id() starts at 0.
-- Batch 1 (ids 0, 1): all rows skipped (NULL and 0 / -0.0).
-- Batch 2 (ids 2, 3): all rows live.
-- Batch 3 (ids 4, 5): mixed (NULL then live).
statement
INSERT INTO dividends
SELECT id,
       CASE WHEN id IN (0, 4) THEN NULL WHEN id = 1 THEN 0 ELSE 3 END,
       CASE WHEN id IN (0, 4) THEN NULL WHEN id = 1 THEN -0.0D ELSE 3.0D END,
       CASE WHEN id IN (0, 4) THEN NULL WHEN id = 1 THEN CAST(0.00 AS DECIMAL(10, 2)) ELSE CAST(3.00 AS DECIMAL(10, 2)) END
FROM range(0, 6, 1, 1)

query expect_native(divide)
SELECT id, monotonically_increasing_id() / d FROM dividends

query expect_native(integraldivide)
SELECT id, monotonically_increasing_id() DIV d FROM dividends

query expect_native(remainder)
SELECT id, monotonically_increasing_id() % d FROM dividends

query expect_native(divide)
SELECT id, try_divide(monotonically_increasing_id(), d) FROM dividends

query expect_native(divide)
SELECT id, monotonically_increasing_id() / d_dbl FROM dividends

query expect_native(divide)
SELECT id, CAST(monotonically_increasing_id() AS DECIMAL(10, 2)) / d_dec FROM dividends

query expect_native(remainder)
SELECT id, CAST(monotonically_increasing_id() AS DECIMAL(38, 10)) % CAST(d AS DECIMAL(38, 0)) FROM dividends

query expect_native(divide)
SELECT id, rand(42) / d FROM dividends

query expect_native(remainder)
SELECT id, rand(42) % d_dbl FROM dividends
