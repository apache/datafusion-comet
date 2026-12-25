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

-- transform() keeps its lambda's nullability, so these arrays declare their elements not null.
-- Padding, or a NULL item, needs a nullable result.

statement
CREATE TABLE test_ai_transform(n int, pos int) USING parquet

statement
INSERT INTO test_ai_transform VALUES (2, 5), (3, -5), (1, 2), (2, NULL), (NULL, 3)

query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> x > 1), pos, true), array_insert(transform(sequence(1, n), x -> x > 1), 1, CAST(NULL AS BOOLEAN)) FROM test_ai_transform

query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> x * 1.5D), pos, -0.0D) FROM test_ai_transform

-- An int fits DECIMAL(38, 18), so the cast can't overflow and Spark keeps the elements not null.
query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> CAST(x AS DECIMAL(38, 18))), pos, CAST(-0.000000000000000001 AS DECIMAL(38, 18))) FROM test_ai_transform

query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> CAST(x AS FLOAT)), pos, CAST('NaN' AS FLOAT)) FROM test_ai_transform

query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> CAST(CAST(x AS STRING) AS BINARY)), pos, X'00') FROM test_ai_transform

-- An int fits DECIMAL(10, 2), so the cast can't overflow and Spark keeps the elements not null.
query expect_native(array_insert)
SELECT n, pos, array_insert(transform(sequence(1, n), x -> CAST(x AS DECIMAL(10, 2))), pos, CAST(-0.01 AS DECIMAL(10, 2))) FROM test_ai_transform

query expect_native(array_insert)
SELECT n, pos, array_insert(sequence(CAST(1 AS TINYINT), CAST(n AS TINYINT)), pos, CAST(-128 AS TINYINT)) FROM test_ai_transform
