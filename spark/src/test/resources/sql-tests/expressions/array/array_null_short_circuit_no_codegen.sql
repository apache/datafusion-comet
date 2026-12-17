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

-- Interpreted projections and aggregates evaluate the shared cast on demand. A NULL array
-- skips the cast even with subexpression elimination enabled.
-- https://github.com/apache/datafusion-comet/issues/7814

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.sql.subexpressionElimination.enabled=true
-- Config: spark.sql.codegen.factoryMode=NO_CODEGEN

statement
CREATE TABLE array_null_short_circuit_no_codegen(ai array<int>, s string, i string) USING parquet

-- `s` is malformed only where the array is NULL. COALESCE(1) writes a single file, so the NULL
-- arrays share a batch with the others.
statement
INSERT INTO array_null_short_circuit_no_codegen SELECT /*+ COALESCE(1) */ * FROM VALUES
  (NULL, 'bad', 'bad'),
  (array(1, 2), '2', '1'),
  (array(3), '-1', '0'),
  (NULL, 'worse', 'worse'),
  (array(4, NULL, 5), '3', '2')
  AS v(ai, s, i)

-- A projection's expressions share the cast
query expect_native(array_contains, array_position)
SELECT array_contains(ai, CAST(s AS INT)), array_position(ai, CAST(s AS INT))
FROM array_null_short_circuit_no_codegen

query expect_native(element_at, array_position)
SELECT element_at(ai, CAST(s AS INT)), array_position(ai, CAST(s AS INT))
FROM array_null_short_circuit_no_codegen

-- So do a shuffle's partitioning keys, for hash and range partitioning, and a
-- TakeOrderedAndProject's projection list
query
SELECT ai, s FROM array_null_short_circuit_no_codegen
DISTRIBUTE BY array_contains(ai, CAST(s AS INT)), array_position(ai, CAST(s AS INT))

query
SELECT ai, s FROM array_null_short_circuit_no_codegen
ORDER BY array_contains(ai, CAST(s AS INT)), array_position(ai, CAST(s AS INT)), s

query expect_native(array_contains, array_position)
SELECT array_contains(ai, CAST(s AS INT)), array_position(ai, CAST(s AS INT))
FROM (SELECT * FROM array_null_short_circuit_no_codegen ORDER BY i LIMIT 10)

-- An aggregate's update expressions still share the cast, with or without grouping keys
query expect_native(array_position, array_contains)
SELECT sum(array_position(ai, CAST(s AS INT))), max(array_contains(ai, CAST(s AS INT)))
FROM array_null_short_circuit_no_codegen

query expect_native(array_position, array_contains)
SELECT i, sum(array_position(ai, CAST(s AS INT))), max(array_contains(ai, CAST(s AS INT)))
FROM array_null_short_circuit_no_codegen GROUP BY i
