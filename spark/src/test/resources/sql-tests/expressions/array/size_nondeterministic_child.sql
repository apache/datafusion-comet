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

-- Native `size` returns -1 for NULL, so Comet emits a `CASE WHEN <child> IS NOT NULL` guard only
-- when a NULL child must return NULL (`!legacySizeOfNull && child.nullable`). Only that guarded
-- shape serializes the child twice and dispatches a nondeterministic child; unguarded shapes
-- serialize the child once and stay native (https://github.com/apache/datafusion-comet/issues/7875).

statement
CREATE TABLE test_size_nondet(_1 int, arr array<int>, m map<int, int>) USING parquet

statement
INSERT INTO test_size_nondet
SELECT id, IF(id % 4 = 3, NULL, array(id, id + 1)), IF(id % 4 = 3, NULL, map(id, id + 1))
FROM range(0, 16)

-- Guarded mode: NULL input must return NULL, so a nullable nondeterministic child is dispatched
statement
SET spark.sql.legacy.sizeOfNull=false

query expect_dispatch(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, array(1), CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

-- A column array makes the dispatched kernel copy a ListVector
query expect_dispatch(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, arr, CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

query expect_dispatch(size)
SELECT _1, size(shuffle(arr)) AS s
FROM test_size_nondet

query expect_dispatch(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, m, CAST(NULL AS MAP<INT, INT>))) AS s
FROM test_size_nondet

-- Non-nullable child needs no NULL guard even when legacySizeOfNull is false
query expect_native(size)
SELECT _1, size(array(monotonically_increasing_id())) AS s
FROM test_size_nondet

query expect_native(size)
SELECT size(array(rand(), 1.0))

query expect_native(size)
SELECT _1, size(array(rand(), 1.0)) AS s
FROM test_size_nondet

query expect_native(size)
SELECT _1, size(IF(_1 % 2 = 0, array(1), CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

-- Legacy mode: native `size` returns -1 for NULL without a guard, so every child stays native
statement
SET spark.sql.legacy.sizeOfNull=true

query expect_native(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, array(1), CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

query expect_native(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, arr, CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

query expect_native(size, shuffle)
SELECT _1, size(shuffle(arr)) AS s
FROM test_size_nondet

query expect_native(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, m, CAST(NULL AS MAP<INT, INT>))) AS s
FROM test_size_nondet

query expect_native(size)
SELECT _1, size(array(monotonically_increasing_id())) AS s
FROM test_size_nondet

query expect_native(size)
SELECT size(array(rand(), 1.0))

-- `array_size` lowers to `Size(child, legacySizeOfNull = false)` regardless of the legacy conf
query expect_dispatch(size)
SELECT _1, array_size(IF(monotonically_increasing_id() % 2 = 0, array(1), CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

query expect_native(size)
SELECT _1, array_size(array(monotonically_increasing_id())) AS s
FROM test_size_nondet

-- Under ANSI mode, Spark sets `Size.legacySizeOfNull` to false even with legacySizeOfNull=true
statement
SET spark.sql.ansi.enabled=true

query expect_dispatch(size)
SELECT _1, size(IF(monotonically_increasing_id() % 2 = 0, array(1), CAST(NULL AS ARRAY<INT>))) AS s
FROM test_size_nondet

query expect_native(size)
SELECT _1, size(array(monotonically_increasing_id())) AS s
FROM test_size_nondet

-- Without the codegen dispatcher, unguarded shapes stay native while the guarded shape falls back
statement
SET spark.sql.ansi.enabled=false

statement
SET spark.comet.exec.scalaUDF.codegen.enabled=false

query expect_native(size, shuffle)
SELECT _1, size(shuffle(arr)) AS s
FROM test_size_nondet

statement
SET spark.sql.legacy.sizeOfNull=false

query expect_native(size)
SELECT _1, size(array(rand(), 1.0)) AS s
FROM test_size_nondet

query expect_fallback(because the `NULL` guard would evaluate it twice)
SELECT _1, size(shuffle(arr)) AS s
FROM test_size_nondet
