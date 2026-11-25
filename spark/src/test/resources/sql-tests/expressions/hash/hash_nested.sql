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

-- Config: spark.sql.legacy.allowHashOnMapType=true

-- Primitive arrays read from Parquet, including empty arrays, NULL arrays and NULL elements.
statement
CREATE TABLE test_hash_array_int(c ARRAY<INT>) USING parquet

statement
INSERT INTO test_hash_array_int
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (array(1, 2, 3)),
  (array(-1, 0, 1)),
  (CAST(array() AS ARRAY<INT>)),
  (CAST(NULL AS ARRAY<INT>)),
  (array(CAST(NULL AS INT))),
  (array(1, NULL, 3))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_array_int

statement
CREATE TABLE test_hash_array_string(c ARRAY<STRING>) USING parquet

statement
INSERT INTO test_hash_array_string
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (array('hello', 'world')),
  (array('Spark', 'SQL')),
  (array('')),
  (CAST(array() AS ARRAY<STRING>)),
  (CAST(NULL AS ARRAY<STRING>)),
  (array(CAST(NULL AS STRING))),
  (array('a', NULL, 'b'))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_array_string

-- Repeated string elements written to one file with Parquet dictionary encoding on and off.
statement
SET parquet.enable.dictionary=true

statement
CREATE TABLE test_hash_array_string_dict(c ARRAY<STRING>) USING parquet

statement
INSERT INTO test_hash_array_string_dict
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (array('a', 'b')),
  (array('a', 'b')),
  (array('c')),
  (CAST(NULL AS ARRAY<STRING>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_array_string_dict

-- Filtering out the NULL array row leaves no NULL lists or elements, hitting the fast string-list loop.
query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_array_string_dict WHERE c IS NOT NULL

statement
SET parquet.enable.dictionary=false

statement
CREATE TABLE test_hash_array_string_plain(c ARRAY<STRING>) USING parquet

statement
INSERT INTO test_hash_array_string_plain
SELECT /*+ COALESCE(1) */ c FROM test_hash_array_string_dict

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_array_string_plain

statement
RESET parquet.enable.dictionary

statement
CREATE TABLE test_hash_array_double(c ARRAY<DOUBLE>) USING parquet

statement
INSERT INTO test_hash_array_double
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (array(1.0D, 2.0D, 3.0D)),
  (array(-1.0D, 0.0D, 1.0D)),
  (array(double('-0.0'), double('0.0'), double('NaN'))),
  (CAST(array() AS ARRAY<DOUBLE>)),
  (CAST(NULL AS ARRAY<DOUBLE>)),
  (array(CAST(NULL AS DOUBLE)))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_array_double

-- Nested arrays (array of arrays), including empty inner arrays and NULL inner elements.
statement
CREATE TABLE test_hash_nested_array(c ARRAY<ARRAY<INT>>) USING parquet

statement
INSERT INTO test_hash_nested_array
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (array(array(1, 2), array(3, 4))),
  (array(CAST(array() AS ARRAY<INT>), array(1))),
  (CAST(array() AS ARRAY<ARRAY<INT>>)),
  (CAST(NULL AS ARRAY<ARRAY<INT>>)),
  (array(CAST(NULL AS ARRAY<INT>))),
  (array(array(1, NULL), CAST(NULL AS ARRAY<INT>)))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_nested_array

-- Flat, nested, array-containing and deeply nested structs.
statement
CREATE TABLE test_hash_struct(c STRUCT<a: INT, b: STRING>) USING parquet

statement
INSERT INTO test_hash_struct
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (named_struct('a', 1, 'b', 'hello')),
  (named_struct('a', -1, 'b', '')),
  (named_struct('a', CAST(NULL AS INT), 'b', 'test')),
  (named_struct('a', 42, 'b', CAST(NULL AS STRING))),
  (CAST(NULL AS STRUCT<a: INT, b: STRING>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_struct

statement
CREATE TABLE test_hash_nested_struct(c STRUCT<a: INT, b: STRUCT<x: STRING, y: DOUBLE>>) USING parquet

statement
INSERT INTO test_hash_nested_struct
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (named_struct('a', 1, 'b', named_struct('x', 'hello', 'y', 3.14D))),
  (named_struct('a', 2, 'b', named_struct('x', '', 'y', 0.0D))),
  (named_struct('a', 3, 'b', CAST(NULL AS STRUCT<x: STRING, y: DOUBLE>))),
  (CAST(NULL AS STRUCT<a: INT, b: STRUCT<x: STRING, y: DOUBLE>>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_nested_struct

statement
CREATE TABLE test_hash_struct_with_array(c STRUCT<a: INT, b: ARRAY<STRING>>) USING parquet

statement
INSERT INTO test_hash_struct_with_array
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (named_struct('a', 1, 'b', array('x', 'y'))),
  (named_struct('a', 2, 'b', CAST(array() AS ARRAY<STRING>))),
  (named_struct('a', 3, 'b', CAST(NULL AS ARRAY<STRING>))),
  (CAST(NULL AS STRUCT<a: INT, b: ARRAY<STRING>>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_struct_with_array

statement
CREATE TABLE test_hash_deep_nested(c STRUCT<a: INT, b: STRUCT<x: STRING, y: ARRAY<STRUCT<p: INT, q: STRING>>>>) USING parquet

statement
INSERT INTO test_hash_deep_nested
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (named_struct('a', 1, 'b', named_struct('x', 'hello', 'y', array(named_struct('p', 10, 'q', 'foo'), named_struct('p', 20, 'q', 'bar'))))),
  (named_struct('a', 2, 'b', named_struct('x', '', 'y', array(named_struct('p', 30, 'q', CAST(NULL AS STRING)))))),
  (CAST(NULL AS STRUCT<a: INT, b: STRUCT<x: STRING, y: ARRAY<STRUCT<p: INT, q: STRING>>>>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_deep_nested

-- Maps with primitive and complex value types.
statement
CREATE TABLE test_hash_map(c MAP<STRING, INT>) USING parquet

statement
INSERT INTO test_hash_map
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (map('a', 1, 'b', 2)),
  (map('x', -1)),
  (CAST(map() AS MAP<STRING, INT>)),
  (CAST(NULL AS MAP<STRING, INT>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_map

-- Maps with array values take the recursive per-entry map path.
statement
CREATE TABLE test_hash_map_complex(c MAP<STRING, ARRAY<INT>>) USING parquet

statement
INSERT INTO test_hash_map_complex
SELECT /*+ COALESCE(1) */ c FROM VALUES
  (map('a', array(1, 2), 'b', array(3))),
  (map('x', CAST(array() AS ARRAY<INT>))),
  (map('n', CAST(NULL AS ARRAY<INT>))),
  (CAST(map() AS MAP<STRING, ARRAY<INT>>)),
  (CAST(NULL AS MAP<STRING, ARRAY<INT>>))
AS v(c)

query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_map_complex

-- Filtering out the NULL map row exercises the null-free outer map loop on the recursive path.
query expect_native(hash, xxhash64)
SELECT c, hash(c), xxhash64(c) FROM test_hash_map_complex WHERE c IS NOT NULL

-- Multi-column chaining with arrays and structs in both child orders.
statement
CREATE TABLE test_hash_multi_array(a INT, b ARRAY<INT>, c STRING) USING parquet

statement
INSERT INTO test_hash_multi_array
SELECT /*+ COALESCE(1) */ a, b, c FROM VALUES
  (1, array(1, 2, 3), 'hello'),
  (2, CAST(array() AS ARRAY<INT>), ''),
  (CAST(NULL AS INT), CAST(NULL AS ARRAY<INT>), CAST(NULL AS STRING)),
  (3, array(-1, 0, 1), 'test')
AS v(a, b, c)

query expect_native(hash, xxhash64)
SELECT hash(a, b, c), xxhash64(a, b, c), hash(b), xxhash64(b), hash(a, c), xxhash64(a, c) FROM test_hash_multi_array

statement
CREATE TABLE test_hash_multi_struct(a INT, b STRUCT<x: INT, y: STRING>) USING parquet

statement
INSERT INTO test_hash_multi_struct
SELECT /*+ COALESCE(1) */ a, b FROM VALUES
  (1, named_struct('x', 10, 'y', 'hello')),
  (2, named_struct('x', 20, 'y', '')),
  (CAST(NULL AS INT), CAST(NULL AS STRUCT<x: INT, y: STRING>)),
  (3, named_struct('x', CAST(NULL AS INT), 'y', 'test'))
AS v(a, b)

query expect_native(hash, xxhash64)
SELECT hash(a, b), xxhash64(a, b), hash(b, a), xxhash64(b, a), hash(b), xxhash64(b) FROM test_hash_multi_struct

-- Non-null rows with empty string and empty array exercise the null-free paths and chaining.
statement
CREATE TABLE test_hash_empty_strings_arrays(s STRING, a ARRAY<INT>) USING parquet

statement
INSERT INTO test_hash_empty_strings_arrays
SELECT /*+ COALESCE(1) */ s, a FROM VALUES
  ('', CAST(array() AS ARRAY<INT>)),
  ('a', array(1))
AS v(s, a)

query expect_native(hash, xxhash64)
SELECT hash(s), xxhash64(s), hash(a), xxhash64(a), hash(s, a), xxhash64(s, a) FROM test_hash_empty_strings_arrays

-- Single-row all-NULL file: every column leaves the initial hash seed unchanged.
statement
CREATE TABLE test_hash_all_nulls(a INT, b STRING, c ARRAY<INT>) USING parquet

statement
INSERT INTO test_hash_all_nulls VALUES (NULL, NULL, NULL)

query expect_native(hash, xxhash64)
SELECT hash(a), xxhash64(a), hash(b), xxhash64(b), hash(c), xxhash64(c), hash(a, b, c), xxhash64(a, b, c) FROM test_hash_all_nulls

-- 1000-element array read from Parquet.
statement
CREATE TABLE test_hash_large_array(c ARRAY<INT>) USING parquet

statement
INSERT INTO test_hash_large_array SELECT sequence(1, 1000)

query expect_native(hash, xxhash64)
SELECT hash(c), xxhash64(c) FROM test_hash_large_array

-- An array of flat structs is hashed by element position, batching the rows that still have an
-- element at that position. One file keeps the rows in one batch, so rows of different lengths,
-- an empty and a NULL array, a NULL element and NULL fields check that each element's hash is
-- chained onto its own row.
statement
CREATE TABLE test_hash_array_struct(id INT, c ARRAY<STRUCT<a: INT, b: STRING>>) USING parquet

statement
INSERT INTO test_hash_array_struct
SELECT /*+ COALESCE(1) */ id, c FROM VALUES
  (1, array(named_struct('a', 1, 'b', 'x'))),
  (2, array(named_struct('a', 1, 'b', 'x'), named_struct('a', 2, 'b', 'yy'))),
  (3, array(named_struct('a', -1, 'b', ''), named_struct('a', 0, 'b', 'z'), named_struct('a', 7, 'b', 'w'))),
  (4, array()),
  (5, NULL),
  (6, array(named_struct('a', NULL, 'b', 'nullfield'))),
  (7, array(CAST(NULL AS STRUCT<a: INT, b: STRING>))),
  (8, array(named_struct('a', 9, 'b', NULL), named_struct('a', 9, 'b', NULL))),
  (9, array(named_struct('a', 1, 'b', 'x'), named_struct('a', 1, 'b', 'x')))
AS v(id, c)

query expect_native(hash, xxhash64)
SELECT id, c, hash(c), xxhash64(c) FROM test_hash_array_struct ORDER BY id

-- When every row has the same length, the batched path skips tracking which rows remain.
query expect_native(hash, xxhash64)
SELECT id, hash(c), xxhash64(c) FROM test_hash_array_struct WHERE id IN (2, 8, 9) ORDER BY id

-- A struct with an array field is not batched and is hashed one element at a time.
-- The two-column hashes seed that path with the hash of plain. Row 5 holds two non-empty
-- elements, so the result depends on the order they are chained in.
statement
CREATE TABLE test_hash_array_nested_struct(id INT, nested ARRAY<STRUCT<l: ARRAY<INT>>>, plain ARRAY<STRUCT<a: INT, b: STRING>>) USING parquet

statement
INSERT INTO test_hash_array_nested_struct
SELECT /*+ COALESCE(1) */ id, nested, plain FROM VALUES
  (1, array(named_struct('l', array(1, 2))), array(named_struct('a', 1, 'b', 'x'))),
  (2, array(named_struct('l', array()), named_struct('l', array(3))), array(named_struct('a', 2, 'b', 'y'))),
  (3, array(named_struct('l', CAST(NULL AS ARRAY<INT>))), NULL),
  (4, NULL, array(named_struct('a', 3, 'b', 'z'))),
  (5, array(named_struct('l', array(1)), named_struct('l', array(2))), array(named_struct('a', 4, 'b', 'w')))
AS v(id, nested, plain)

query expect_native(hash, xxhash64)
SELECT id, hash(nested), xxhash64(nested), hash(plain, nested), xxhash64(plain, nested) FROM test_hash_array_nested_struct ORDER BY id

-- On its own, row 4 gives nested a batch with no elements, which must keep the hash of plain.
query expect_native(hash, xxhash64)
SELECT id, hash(plain, nested), xxhash64(plain, nested) FROM test_hash_array_nested_struct WHERE id = 4
