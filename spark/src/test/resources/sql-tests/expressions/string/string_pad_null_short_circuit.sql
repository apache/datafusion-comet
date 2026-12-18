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

-- lpad and rpad are null-intolerant TernaryExpressions in Spark, which return NULL for a NULL
-- string without evaluating the length. Comet evaluates the length only where the string is not
-- NULL, so an ANSI cast of a malformed length cannot raise on a row that Spark skips.
-- https://github.com/apache/datafusion-comet/issues/7583

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.sql.subexpressionElimination.enabled=true

statement
CREATE TABLE pad_null_short_circuit(s STRING, n STRING) USING parquet

-- `n` is malformed only where `s` is NULL. COALESCE(1) writes a single file, so the NULL strings
-- share a batch with the others.
statement
INSERT INTO pad_null_short_circuit SELECT /*+ COALESCE(1) */ * FROM VALUES
  (CAST(NULL AS STRING), 'bad'),
  ('x', '3'),
  ('y', CAST(NULL AS STRING)),
  (CAST(NULL AS STRING), 'worse')
  AS v(s, n)

query expect_native(lpad)
SELECT lpad(s, CAST(n AS INT), '_') FROM pad_null_short_circuit

query expect_native(rpad)
SELECT rpad(s, CAST(n AS INT), '_') FROM pad_null_short_circuit

-- The two-argument form from the issue
query expect_native(lpad)
SELECT lpad(s, CAST(n AS INT)) FROM pad_null_short_circuit

query expect_native(rpad)
SELECT rpad(s, CAST(n AS INT)) FROM pad_null_short_circuit

-- `n || 'x'` is malformed on a row whose `s` is not NULL, where Spark evaluates it and raises
query expect_error_class(CAST_INVALID_INPUT)
SELECT lpad(s, CAST(n || 'x' AS INT), '_') FROM pad_null_short_circuit

query expect_error_class(CAST_INVALID_INPUT)
SELECT rpad(s, CAST(n || 'x' AS INT), '_') FROM pad_null_short_circuit

-- Spark evaluates a shared cast for every row before either pad, so it raises on a NULL row too
query expect_error_class(CAST_INVALID_INPUT)
SELECT lpad(s, CAST(n AS INT), '_'), rpad(s, CAST(n AS INT), '_')
FROM pad_null_short_circuit

statement
CREATE TABLE pad_all_null(s STRING, n STRING) USING parquet

-- Every length is malformed, so evaluating any of them would raise
statement
INSERT INTO pad_all_null SELECT /*+ COALESCE(1) */ * FROM VALUES
  (CAST(NULL AS STRING), 'bad'),
  (CAST(NULL AS STRING), 'worse')
  AS v(s, n)

query expect_native(lpad)
SELECT lpad(s, CAST(n AS INT), '_') FROM pad_all_null

query expect_native(rpad)
SELECT rpad(s, CAST(n AS INT), '_') FROM pad_all_null
