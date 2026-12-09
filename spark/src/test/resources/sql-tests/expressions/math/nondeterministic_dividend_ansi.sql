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

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.comet.batchSize=2

statement
CREATE TABLE dividends_ansi(id BIGINT, d BIGINT, d_null_or_zero BIGINT) USING parquet

-- Single file so monotonically_increasing_id() starts at 0.
-- d has NULLs on ids 0, 1 (all-skipped batch) and 4 (mixed batch) and 3 on ids 2, 3, 5.
-- d_null_or_zero also has 0 on id 1 for try_divide under ANSI.
statement
INSERT INTO dividends_ansi
SELECT id,
       CASE WHEN id IN (0, 1, 4) THEN NULL ELSE 3 END,
       CASE WHEN id IN (0, 4) THEN NULL WHEN id = 1 THEN 0 ELSE 3 END
FROM range(0, 6, 1, 1)

query expect_native(divide)
SELECT id, monotonically_increasing_id() / d FROM dividends_ansi

query expect_native(integraldivide)
SELECT id, monotonically_increasing_id() DIV d FROM dividends_ansi

query expect_native(remainder)
SELECT id, monotonically_increasing_id() % d FROM dividends_ansi

query expect_native(divide)
SELECT id, try_divide(monotonically_increasing_id(), d_null_or_zero) FROM dividends_ansi

-- When a shared raising subexpression prevents masking a nondeterministic dividend,
-- fall back so Comet matches Spark rather than advancing state on skipped rows.
statement
CREATE TABLE dividends_shared(id BIGINT, d BIGINT, txt STRING) USING parquet

statement
INSERT INTO dividends_shared
SELECT id, CASE WHEN id IN (0, 1, 4) THEN NULL ELSE 3 END, '10'
FROM range(0, 6, 1, 1)

query expect_fallback(Cannot skip nondeterministic dividend on rows Spark skips)
SELECT id, CAST(txt AS BIGINT), (monotonically_increasing_id() + CAST(txt AS BIGINT)) / d
FROM dividends_shared
