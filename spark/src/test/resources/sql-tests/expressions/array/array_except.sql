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

-- Config: spark.comet.expression.ArrayExcept.allowIncompatible=true

statement
CREATE TABLE test_array_except(a array<int>, b array<int>) USING parquet

statement
INSERT INTO test_array_except VALUES (array(1, 2, 3), array(2, 3, 4)), (array(1, 2), array()), (array(), array(1)), (NULL, array(1)), (array(1, NULL), array(NULL))

query
SELECT array_except(a, b) FROM test_array_except

-- column + literal
query
SELECT array_except(a, array(2, 3)) FROM test_array_except

-- literal + column
query
SELECT array_except(array(1, 2, 3), b) FROM test_array_except

-- literal + literal
query
SELECT array_except(array(1, 2, 3), array(2, 3, 4)), array_except(array(1, 2), array()), array_except(array(), array(1)), array_except(cast(NULL as array<int>), array(1))

-- double arrays with NaN/Infinity
statement
CREATE TABLE test_except_dbl(a array<double>, b array<double>) USING parquet

statement
INSERT INTO test_except_dbl VALUES
  (array(1.0, 2.0, double('NaN')), array(2.0, double('NaN'))),
  (array(double('NaN'), 1.0, 2.0), array(1.0)),
  (array(double('NaN'), double('NaN'), 1.0), array(double('NaN'))),
  (array(1.0, 2.0), array(double('NaN'))),
  (array(double('NaN'), 1.0), array(2.0)),
  (array(double('Infinity'), 1.0, double('-Infinity')), array(double('Infinity'))),
  (array(double('Infinity'), double('-Infinity')), array(double('-Infinity'))),
  (array(1.0, 2.0, NULL), array(2.0, NULL)),
  (array(double('NaN'), NULL), array(NULL))

query
SELECT a, b, array_except(a, b) FROM test_except_dbl

-- float arrays with NaN/Infinity
statement
CREATE TABLE test_except_float(a array<float>, b array<float>) USING parquet

statement
INSERT INTO test_except_float VALUES
  (array(cast(1.0 as float), cast(2.0 as float), float('NaN')), array(cast(2.0 as float), float('NaN'))),
  (array(float('NaN'), float('NaN'), cast(1.0 as float)), array(float('NaN'))),
  (array(cast(1.0 as float), cast(2.0 as float)), array(float('NaN'))),
  (array(float('Infinity'), cast(1.0 as float), float('-Infinity')), array(float('Infinity'))),
  (array(cast(1.0 as float), cast(2.0 as float), NULL), array(cast(2.0 as float), NULL))

query
SELECT a, b, array_except(a, b) FROM test_except_float

-- sequence() declares its elements not null, and array() with a NULL or a column does not. The
-- native function needs both operands of one type, so these mix the two in both orders.
statement
CREATE TABLE test_array_except_nullability(n int, v int) USING parquet

statement
INSERT INTO test_array_except_nullability VALUES (1, 1), (3, NULL), (0, 2), (NULL, 3)

query expect_native(array_except)
SELECT n, array_except(sequence(1, n), array(v, 2)), array_except(array(v, 2, NULL), sequence(1, n)) FROM test_array_except_nullability

query expect_native(array_except)
SELECT n, array_except(transform(sequence(1, n), x -> sequence(1, x)), array(array(1), array(v))) FROM test_array_except_nullability

-- Native array_except does not take struct elements, so this checks the fallback still matches
-- Spark when the struct fields differ in nullability.
query expect_fallback(data type not supported)
SELECT n, array_except(transform(sequence(1, n), x -> named_struct('a', x)), array(named_struct('a', v), named_struct('a', 2), NULL)), array_except(array(named_struct('a', v), named_struct('a', 2)), transform(sequence(1, n), x -> named_struct('a', x))) FROM test_array_except_nullability

-- A non-null sibling through coalesce, so a native consumer sees the result next to an array
-- whose elements are declared not null. The first query has operands of one type, the second
-- mixes the two.
query expect_native(array_except)
SELECT n, coalesce(array_except(sequence(1, n), sequence(1, 2)), sequence(1, n)), coalesce(array_except(sequence(1, n), array(v, 2)), sequence(1, n)) FROM test_array_except_nullability

-- Date arrays: sequence() of dates declares its elements not null.
query expect_native(array_except)
SELECT n, array_except(sequence(DATE'2024-01-01', date_add(DATE'2024-01-01', n)), array(DATE'2024-01-02', CAST(NULL AS DATE))), array_except(array(date_add(DATE'2024-01-01', v), CAST(NULL AS DATE)), sequence(DATE'2024-01-01', date_add(DATE'2024-01-01', n))) FROM test_array_except_nullability

query expect_native(array_except)
SELECT n, array_except(transform(sequence(1, n), x -> sequence(DATE'2024-01-01', date_add(DATE'2024-01-01', x))), array(array(DATE'2024-01-01', DATE'2024-01-02'), array(CAST(NULL AS DATE)))) FROM test_array_except_nullability
