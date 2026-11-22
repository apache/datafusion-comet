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

-- Spark's interpreted projection evaluates a subexpression it eliminates only when an expression
-- asks for it, so a lookup on a NULL map never evaluates its key. The dispatcher evaluates a
-- repeat in the key on every row, so Comet declines to dispatch such a lookup. NO_CODEGEN
-- already turns whole-stage codegen off; the wholeStage line matches the reported setup.

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.sql.subexpressionElimination.enabled=true
-- Config: spark.sql.codegen.wholeStage=false
-- Config: spark.sql.codegen.factoryMode=NO_CODEGEN
-- Config: spark.sql.shuffle.partitions=10

-- The key `CAST(s AS DOUBLE)` fails only on the row whose map is NULL.
statement
CREATE TABLE test_map_lookup_interpreted(m map<double, int>, s string) USING parquet

statement
INSERT INTO test_map_lookup_interpreted VALUES
  (CAST(NULL AS MAP<DOUBLE, INT>), 'abc'),
  (map(2.0D, 1), '1'),
  (map(4.0D, CAST(NULL AS INT)), '2')

-- Spark's project returns NULL for the NULL map, so the repeated lookup falls back
query expect_fallback(holds a subexpression that the operator's other expressions share)
SELECT element_at(m, CAST(s AS DOUBLE) + CAST(s AS DOUBLE)) IS NULL
FROM test_map_lookup_interpreted

-- Without a repeat the dispatcher skips the key on the NULL-map row as Spark does
query expect_dispatch(element_at)
SELECT element_at(m, CAST(s AS DOUBLE)) IS NULL FROM test_map_lookup_interpreted

query expect_dispatch(getmapvalue)
SELECT m[CAST(s AS DOUBLE)] IS NULL FROM test_map_lookup_interpreted

-- Native shuffle declines the hash key; JVM columnar shuffle evaluates it with Spark's projection
query
SELECT s FROM test_map_lookup_interpreted
DISTRIBUTE BY element_at(m, CAST(s AS DOUBLE) + CAST(s AS DOUBLE))

-- Native shuffle declines the range key too, and the sort above it falls back
query expect_fallback(holds a subexpression that the operator's other expressions share)
SELECT s FROM test_map_lookup_interpreted
ORDER BY element_at(m, CAST(s AS DOUBLE) + CAST(s AS DOUBLE)), s

-- The subquery keeps the projection above the sort, as a TakeOrderedAndProject
query expect_fallback(unsupported projection)
SELECT element_at(m, CAST(s AS DOUBLE) + CAST(s AS DOUBLE)) IS NULL
FROM (SELECT m, s FROM test_map_lookup_interpreted ORDER BY s)
LIMIT 10

-- With elimination off neither side shares the repeat, so the lookup is dispatched
statement
SET spark.sql.subexpressionElimination.enabled=false

query expect_dispatch(element_at)
SELECT element_at(m, CAST(s AS DOUBLE) + CAST(s AS DOUBLE)) IS NULL
FROM test_map_lookup_interpreted
