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

-- Spark evaluates the second argument only for the rows whose first argument is NaN, so an error
-- it would raise on any other row must not surface.

-- Config: spark.sql.ansi.enabled=true

statement
CREATE TABLE test_nanvl_ansi(a double, b int) USING parquet

statement
INSERT INTO test_nanvl_ansi VALUES (1.0, 0), (CAST('NaN' AS DOUBLE), 2), (NULL, 0)

-- 1 / b raises DIVIDE_BY_ZERO where b = 0, but those rows are not NaN, so it never runs there
query expect_native(nanvl)
SELECT a, b, nanvl(a, 1 / b) FROM test_nanvl_ansi

-- a + NaN is NaN for the rows where a is not NULL, including one where b = 0, so Spark raises the
-- error too
query expect_error_class(DIVIDE_BY_ZERO)
SELECT nanvl(a + CAST('NaN' AS DOUBLE), 1 / b) FROM test_nanvl_ansi

query expect_error_class(DIVIDE_BY_ZERO)
SELECT nanvl(CAST(a + CAST('NaN' AS DOUBLE) AS DOUBLE), 1 / b) FROM test_nanvl_ansi

query expect_native(nanvl)
SELECT a, b, nanvl(a, CAST(b AS DOUBLE)) FROM test_nanvl_ansi
