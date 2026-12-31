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

-- ConfigMatrix: parquet.enable.dictionary=false,true
-- Config: spark.comet.expression.ArrayInsert.allowIncompatible=true
-- Config: spark.comet.expression.ArrayExcept.allowIncompatible=true
-- Config: spark.comet.expression.ArrayIntersect.allowIncompatible=true

-- ============================================================
-- Integer arrays with column arguments
-- ============================================================

statement
CREATE TABLE test_array_insert(arr array<int>, pos int, val int) USING parquet

statement
INSERT INTO test_array_insert VALUES
  (array(1, 2, 3), 2, 10),
  (array(1, 2, 3), 1, 10),
  (array(1, 2, 3), 4, 10),
  (array(), 1, 10),
  (NULL, 1, 10),
  (array(1, 2, 3), NULL, 10),
  (array(1, 2, 3), 3, NULL)

-- basic column arguments
query
SELECT array_insert(arr, pos, val) FROM test_array_insert

statement
CREATE TABLE test_array_insert_short_circuit(
  arr ARRAY<INT>,
  idx INT
) USING parquet

statement
INSERT INTO test_array_insert_short_circuit VALUES
  (NULL, 0),
  (array(1), 1)

-- null source array short-circuits position evaluation
query
SELECT array_insert(arr, element_at(array(1), idx), 9)
FROM test_array_insert_short_circuit

statement
CREATE TABLE test_array_insert_null_pos_short_circuit(
  arr ARRAY<INT>,
  idx INT
) USING parquet

statement
INSERT INTO test_array_insert_null_pos_short_circuit VALUES
  (array(1), 0),
  (array(1), 1),
  (array(1), 2)

-- null position short-circuits item evaluation
query
SELECT array_insert(arr, CAST(NULL AS INT), element_at(array(1), idx))
FROM test_array_insert_null_pos_short_circuit

-- ============================================================
-- Literal arguments (all-literal queries test native eval
-- because CometSqlFileTestSuite disables constant folding)
-- ============================================================

-- basic insert at various positions
query
SELECT array_insert(array(1, 2, 3), 2, 10)

-- prepend (pos=1)
query
SELECT array_insert(array(1, 2, 3), 1, 10)

-- append (pos = len+1)
query
SELECT array_insert(array(1, 2, 3), 4, 10)

-- insert into empty array
query
SELECT array_insert(array(), 1, 10)

-- ============================================================
-- NULL handling
-- ============================================================

-- null array
query
SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, 10)

-- null position
query
SELECT array_insert(array(1, 2, 3), CAST(NULL AS INT), 10)

-- null value (insert null into array)
query
SELECT array_insert(array(1, 2, 3), 2, CAST(NULL AS INT))

-- null value appended beyond end
query
SELECT array_insert(array(1, 2, 3, NULL), 4, CAST(NULL AS INT))

-- array with existing nulls
query
SELECT array_insert(array(1, NULL, 3), 2, 10)

-- ============================================================
-- Positive out-of-bounds (null padding)
-- ============================================================

-- one beyond end
query
SELECT array_insert(array(1, 2, 3), 5, 99)

-- far beyond end
query
SELECT array_insert(array(1, 2, 3), 10, 99)

-- sequence() declares its elements not null. Padding still adds NULLs, so Spark declares the
-- result's elements nullable and Comet must too.
statement
CREATE TABLE test_array_insert_non_null(n int, nb bigint, pos int) USING parquet

statement
INSERT INTO test_array_insert_non_null VALUES
  (2, 2, 5),
  (3, 3, 2),
  (2, 2, 3),
  (2, 2, -3),
  (1, 1, -4),
  (0, 0, 4),
  (2, 2, NULL),
  (NULL, NULL, 3)

query
SELECT n, pos, array_insert(sequence(1, n), pos, 99) FROM test_array_insert_non_null

query
SELECT n, array_insert(sequence(1, n), 6, -1), array_insert(sequence(1, n), -6, -1) FROM test_array_insert_non_null

-- A NULL item needs a nullable result even without padding.
query
SELECT n, pos, array_insert(sequence(1, n), 2, CAST(NULL AS INT)), array_insert(sequence(1, n), 1, if(pos > 2, NULL, pos)) FROM test_array_insert_non_null

-- bigint elements, also declared not null by sequence().
query
SELECT nb, pos, array_insert(sequence(1L, nb), pos, -1L) FROM test_array_insert_non_null

-- An empty array whose elements are declared not null: slice() keeps sequence()'s element field.
query
SELECT pos, array_insert(slice(sequence(1, 1), 1, 0), pos, 7) FROM test_array_insert_non_null

-- array_prepend, and array_append on Spark 4, are rewritten to array_insert.
query
SELECT n, array_prepend(sequence(1, n), CAST(NULL AS INT)), array_prepend(sequence(1, n), pos) FROM test_array_insert_non_null

query
SELECT n, array_append(sequence(1, n), CAST(NULL AS INT)), array_append(sequence(1, n), pos) FROM test_array_insert_non_null

-- The result's elements are nullable and the input's are not, so these mix the two types.
query
SELECT n, pos, if(pos > 2, array_insert(sequence(1, n), 5, 0), sequence(1, n)), coalesce(array_insert(sequence(1, n), pos, 0), sequence(1, n)) FROM test_array_insert_non_null

-- An insert inside the array adds no NULLs, but its result still declares nullable elements.
-- Functions that combine it with the non-null input must still work.
statement
CREATE TABLE test_ai_inrange(n int) USING parquet

statement
INSERT INTO test_ai_inrange VALUES (1), (2), (3), (NULL)

query expect_native(array_insert)
SELECT n, array_union(sequence(1, n), array_insert(sequence(1, n), 1, 0)) FROM test_ai_inrange

query expect_native(array_insert)
SELECT n, array_except(sequence(1, n), array_insert(sequence(1, n), 1, 0)) FROM test_ai_inrange

query expect_native(array_insert)
SELECT n, arrays_overlap(sequence(1, n), array_insert(sequence(1, n), 1, 0)) FROM test_ai_inrange

query expect_native(array_insert)
SELECT n, array_intersect(array_insert(sequence(1, n), 1, 0), sequence(1, n)) FROM test_ai_inrange

-- Arrays of structs, arrays and maps whose elements are declared not null. The serde casts these
-- to fully nullable types before the native kernel runs, so these guard that cast rather than the
-- native change.
query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> named_struct('a', x)), pos, named_struct('a', 0)), array_insert(transform(sequence(1, n), x -> named_struct('a', x)), 2, CAST(NULL AS STRUCT<a: INT>)) FROM test_array_insert_non_null

query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> sequence(1, x)), pos, array(0)), array_insert(transform(sequence(1, n), x -> sequence(1, x)), -6, CAST(NULL AS ARRAY<INT>)) FROM test_array_insert_non_null

query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> map(x, x)), pos, map(0, 0)) FROM test_array_insert_non_null


-- ============================================================
-- Negative indices (non-legacy mode, which is the default)
-- ============================================================

-- -1 appends after last element
query
SELECT array_insert(array(1, 2, 3), -1, 10)

-- -2 inserts before last element
query
SELECT array_insert(array(1, 2, 3), -2, 10)

-- -3 inserts before second-to-last
query
SELECT array_insert(array(1, 2, 3), -3, 10)

-- -4 inserts before first element (len = 3, so -4 = before start)
query
SELECT array_insert(array(1, 2, 3), -4, 10)

-- negative beyond start (null padding)
query
SELECT array_insert(array(1, 2, 3), -5, 10)

-- far negative beyond start
query
SELECT array_insert(array(1, 2, 3), -10, 10)

-- ============================================================
-- pos=0 error
-- Note: Spark throws INVALID_INDEX_OF_ZERO, Comet throws a different message.
-- Cannot use expect_error because patterns differ. This is a known incompatibility.
-- ============================================================

-- ============================================================
-- String arrays
-- ============================================================

statement
CREATE TABLE test_array_insert_str(arr array<string>, pos int, val string) USING parquet

statement
INSERT INTO test_array_insert_str VALUES
  (array('a', 'b', 'c'), 2, 'd'),
  (array('a', 'b', 'c'), 1, 'd'),
  (array('a', 'b', 'c'), 4, 'd'),
  (array(), 1, 'x'),
  (NULL, 1, 'x'),
  (array('a', NULL, 'c'), 2, 'z'),
  (array('a', 'b', 'c'), 3, NULL)

-- column arguments with strings
query
SELECT array_insert(arr, pos, val) FROM test_array_insert_str

-- literal string arrays
query
SELECT array_insert(array('hello', 'world'), 1, 'first')

query
SELECT array_insert(array('hello', 'world'), 3, 'last')

-- empty strings
query
SELECT array_insert(array('', 'a', ''), 2, '')

-- multibyte UTF-8 characters
query
SELECT array_insert(array('hello', 'world'), 2, 'cafe\u0301')

query
SELECT array_insert(array('abc', 'def'), 1, '中文')

-- ============================================================
-- Boolean arrays
-- ============================================================

statement
CREATE TABLE test_array_insert_bool(arr array<boolean>, pos int, val boolean) USING parquet

statement
INSERT INTO test_array_insert_bool VALUES
  (array(true, false, true), 2, false),
  (array(true, false), 3, true),
  (NULL, 1, true),
  (array(true), 1, NULL)

query
SELECT array_insert(arr, pos, val) FROM test_array_insert_bool

query
SELECT array_insert(array(true, false, true), 3, true)

-- ============================================================
-- Double arrays
-- ============================================================

statement
CREATE TABLE test_array_insert_double(arr array<double>, pos int, val double) USING parquet

statement
INSERT INTO test_array_insert_double VALUES
  (array(1.1, 2.2, 3.3), 2, 4.4),
  (array(1.1, 2.2), 3, 0.0),
  (NULL, 1, 1.0),
  (array(1.1, 2.2), 1, NULL)

query
SELECT array_insert(arr, pos, val) FROM test_array_insert_double

-- special float values
query
SELECT array_insert(array(CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), 2, CAST('NaN' AS DOUBLE))

query
SELECT array_insert(array(CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), 2, CAST('Infinity' AS DOUBLE))

query
SELECT array_insert(array(CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), 2, CAST('-Infinity' AS DOUBLE))

-- negative zero
query
SELECT array_insert(array(CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), 1, double('-0.0'))

-- ============================================================
-- Long arrays
-- ============================================================

query
SELECT array_insert(array(CAST(1 AS BIGINT), CAST(2 AS BIGINT)), 2, CAST(3 AS BIGINT))

-- ============================================================
-- Short arrays
-- ============================================================

query
SELECT array_insert(array(CAST(1 AS SMALLINT), CAST(2 AS SMALLINT)), 2, CAST(3 AS SMALLINT))

-- ============================================================
-- Byte arrays
-- ============================================================

query
SELECT array_insert(array(CAST(1 AS TINYINT), CAST(2 AS TINYINT)), 2, CAST(3 AS TINYINT))

-- ============================================================
-- Float arrays
-- ============================================================

query
SELECT array_insert(array(CAST(1.1 AS FLOAT), CAST(2.2 AS FLOAT)), 2, CAST(3.3 AS FLOAT))

-- ============================================================
-- Array of maps (complex element type)
-- The source array's map value is widened to nullable by CometCreateArray, while the standalone
-- item map keeps value non-null because coalesce(id, 0) is non-null. Native ArrayInsert requires
-- the item Arrow type to equal the source element type exactly, so the serde casts both sides to a
-- common deeply-nullable element type. id includes a NULL row (coalesce yields 0).
-- ============================================================

statement
CREATE TABLE test_array_insert_map(id int) USING parquet

statement
INSERT INTO test_array_insert_map VALUES (1), (2), (NULL)

query
SELECT array_insert(array(map(1, coalesce(id, 0))), 2, map(2, coalesce(id, 0))) FROM test_array_insert_map
