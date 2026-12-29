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

statement
CREATE TABLE test_nanvl(a double, b double) USING parquet

statement
INSERT INTO test_nanvl VALUES (1.0, 2.0), (CAST('NaN' AS DOUBLE), 2.0), (CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE)), (NULL, 3.0), (4.0, NULL),
  (CAST('NaN' AS DOUBLE), NULL), (NULL, NULL), (-0.0D, 1.0), (CAST('NaN' AS DOUBLE), -0.0D),
  (CAST('Infinity' AS DOUBLE), 1.0), (CAST('-Infinity' AS DOUBLE), 1.0), (CAST('NaN' AS DOUBLE), CAST('-Infinity' AS DOUBLE))

query expect_native(nanvl)
SELECT a, b, nanvl(a, b) FROM test_nanvl

query expect_native(nanvl)
SELECT a, nanvl(a, 0.0D), nanvl(a, CAST(NULL AS DOUBLE)), nanvl(a, b * 2.0D) FROM test_nanvl

-- The CASE rewrite references the first argument twice, so one that is not a column or literal keeps
-- the codegen dispatcher
query expect_dispatch(nanvl)
SELECT a, nanvl(a * 2.0D, b) FROM test_nanvl

-- A literal first argument, or a cast of one that cannot fail, is free to repeat, so it takes the
-- CASE too
query expect_native(nanvl)
SELECT a, nanvl(0.0D, a), nanvl(CAST('NaN' AS DOUBLE), a), nanvl(CAST(0.0 AS FLOAT), CAST(a AS FLOAT))
FROM test_nanvl

-- Spark draws a random number only for the rows whose first argument is NaN, so a
-- nondeterministic second argument keeps the codegen dispatcher
query expect_dispatch(nanvl)
SELECT a, nanvl(a, rand(0)) FROM test_nanvl

statement
CREATE TABLE test_nanvl_float(a float, b float, d double) USING parquet

statement
INSERT INTO test_nanvl_float VALUES (1.5, 2.5, 3.5), (CAST('NaN' AS FLOAT), 2.5, 0.1), (CAST('NaN' AS FLOAT), CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE)),
  (NULL, 2.5, 3.5), (4.5, NULL, NULL), (CAST('NaN' AS FLOAT), NULL, NULL), (CAST('-0.0' AS FLOAT), 1.0, 1.0), (CAST('-Infinity' AS FLOAT), 1.0, 1.0)

query expect_native(nanvl)
SELECT a, b, nanvl(a, b) FROM test_nanvl_float

-- mixed FLOAT and DOUBLE arguments
query expect_native(nanvl)
SELECT nanvl(a, d), nanvl(d, a) FROM test_nanvl_float

-- literal arguments
query
SELECT nanvl(1.0, 2.0), nanvl(CAST('NaN' AS DOUBLE), 2.0), nanvl(CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE))

-- a costly second argument runs only for the NaN rows
query expect_native(nanvl)
SELECT a, nanvl(a, round(b, 2)) FROM test_nanvl
