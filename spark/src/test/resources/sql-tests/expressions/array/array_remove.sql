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

-- Config: spark.comet.expression.ArrayRemove.allowIncompatible=true

statement
CREATE TABLE test_array_remove(arr array<int>, val int) USING parquet

statement
INSERT INTO test_array_remove VALUES (array(1, 2, 3, 2), 2), (array(1, 2, 3), 4), (array(), 1), (NULL, 1), (array(1, NULL, 3), NULL)

query
SELECT array_remove(arr, val) FROM test_array_remove

-- column + literal
query
SELECT array_remove(arr, 2) FROM test_array_remove

-- literal + column
query
SELECT array_remove(array(1, 2, 3, 2), val) FROM test_array_remove

-- literal + literal
query
SELECT array_remove(array(1, 2, 3, 2), 2), array_remove(array(1, 2, 3), 4), array_remove(array(), 1), array_remove(cast(NULL as array<int>), 1)

-- sequence() and split() declare their elements not null, and a table column does not. Spark
-- ignores that when it compares nested arrays.
statement
CREATE TABLE test_array_remove_nested(n int, s string, aa array<array<int>>) USING parquet

statement
INSERT INTO test_array_remove_nested VALUES (1, 'a,b', array(array(1), array(1, 2))), (3, 'x', array(array(1, 2, 3), NULL)), (2, '', array(array(NULL, 1), array(1, 2))), (NULL, NULL, NULL)

query expect_native(array_remove)
SELECT array_remove(aa, sequence(1, n)) FROM test_array_remove_nested

query expect_native(array_remove)
SELECT array_remove(array_repeat(split(s, ','), 2), array(s)) FROM test_array_remove_nested
