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

-- MinSparkVersion: 4.0

statement
CREATE TABLE test_bit_get_errors(b tinyint, s smallint, i int, l bigint, neg int, pos int) USING parquet

statement
INSERT INTO test_bit_get_errors VALUES (1, 1, 1, 1, -30, 32)

statement
CREATE TABLE test_bit_get_null_value(i int, pos int) USING parquet

statement
INSERT INTO test_bit_get_null_value VALUES (NULL, -1), (NULL, 32), (1, 0)

-- A NULL value returns NULL without checking the position.
query
SELECT bit_get(i, pos), getbit(i, pos) FROM test_bit_get_null_value

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT bit_get(i, neg) FROM test_bit_get_errors

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT bit_get(i, pos) FROM test_bit_get_errors

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT bit_get(b, 8) FROM test_bit_get_errors

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT bit_get(s, 16) FROM test_bit_get_errors

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT bit_get(i, 32) FROM test_bit_get_errors

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT bit_get(l, 64) FROM test_bit_get_errors

query expect_error_class(INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE)
SELECT getbit(i, pos) FROM test_bit_get_errors

query expect_error(expects an integer value in [0, 64), but got 65.)
SELECT bit_get(l, 65) FROM test_bit_get_errors
