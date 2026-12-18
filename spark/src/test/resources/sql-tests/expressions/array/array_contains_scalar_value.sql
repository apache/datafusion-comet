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

-- A value that is only known at runtime, such as a scalar subquery, reaches the native
-- array_contains as a scalar, and the result still needs one row per input row. Spark shares the
-- ANSI cast between the two expressions of each projection, so Comet does not skip the value on
-- rows whose array is NULL, and the function itself sees the scalar.

-- Config: spark.sql.ansi.enabled=true

statement
CREATE TABLE array_contains_scalar_value(ai array<int>) USING parquet

statement
INSERT INTO array_contains_scalar_value SELECT /*+ COALESCE(1) */ * FROM VALUES
  (array(1, 2)),
  (array(3)),
  (NULL),
  (array(4, NULL))
  AS v(ai)

statement
CREATE TABLE array_contains_scalar_value_empty(s string) USING parquet

statement
CREATE TABLE array_contains_scalar_value_one(s string) USING parquet

statement
INSERT INTO array_contains_scalar_value_one VALUES ('2')

-- A NULL value
query expect_native(array_contains)
SELECT array_contains(ai, CAST((SELECT max(s) FROM array_contains_scalar_value_empty) AS INT)),
  CAST((SELECT max(s) FROM array_contains_scalar_value_empty) AS INT)
FROM array_contains_scalar_value

-- A literal array and a NULL value
query expect_native(array_contains)
SELECT array_contains(array(1, 2), CAST((SELECT max(s) FROM array_contains_scalar_value_empty) AS INT)),
  CAST((SELECT max(s) FROM array_contains_scalar_value_empty) AS INT)
FROM array_contains_scalar_value

-- A literal array and a value that is not NULL
query expect_native(array_contains)
SELECT array_contains(array(1, 2), CAST((SELECT max(s) FROM array_contains_scalar_value_one) AS INT)),
  CAST((SELECT max(s) FROM array_contains_scalar_value_one) AS INT)
FROM array_contains_scalar_value

-- A column array and a value that is not NULL
query expect_native(array_contains)
SELECT array_contains(ai, CAST((SELECT max(s) FROM array_contains_scalar_value_one) AS INT)),
  CAST((SELECT max(s) FROM array_contains_scalar_value_one) AS INT)
FROM array_contains_scalar_value
