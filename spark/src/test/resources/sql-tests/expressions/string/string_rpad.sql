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

-- Config: spark.comet.exec.scalaUDF.codegen.enabled=true

statement
CREATE TABLE test_rpad(s string, len int, pad string) USING parquet

statement
INSERT INTO test_rpad VALUES ('hi', 5, 'x'), ('hello', 3, 'x'), ('hi', 5, 'xy'), ('', 3, 'a'), ('', 0, 'x'), (NULL, 5, 'x'), ('hi', 0, 'x'), ('hi', -1, 'x'), ('hi', NULL, 'x'), (NULL, NULL, 'x'), ('hi', 5, NULL), ('hi', 5, ''), ('', 3, ''), ('hi', -100, 'x'), (NULL, NULL, NULL), ('"hi', 7, '"x'), ('café', 7, '中文'), ('é', 5, '🙂')

-- Column padding runs through the codegen dispatcher (issue #5579).
query expect_dispatch(rpad)
SELECT rpad(s, len, pad) FROM test_rpad

query expect_dispatch(rpad)
SELECT rpad(s, 5, pad) FROM test_rpad

query expect_dispatch(rpad)
SELECT rpad('hi', len, pad) FROM test_rpad

query expect_native(rpad)
SELECT rpad('hi', len, 'xy') FROM test_rpad

query expect_native(rpad)
SELECT rpad('hi', len) FROM test_rpad

query expect_native(rpad)
SELECT rpad('hi', len, '中文'), rpad('é', len, '🙂'), rpad('hi', len, ''), rpad('café中文', len, '') FROM test_rpad

query expect_native(rpad)
SELECT rpad(s, len) FROM test_rpad

-- column + column + literal
query expect_native(rpad)
SELECT rpad(s, len, 'x') FROM test_rpad

query expect_native(rpad)
SELECT rpad(s, len, 'xy') FROM test_rpad

-- column + literal + literal
query expect_native(rpad)
SELECT rpad(s, 5, 'x') FROM test_rpad

-- literal + literal + literal
query expect_native(rpad)
SELECT rpad('hi', 5, 'x'), rpad('hello', 3, 'x'), rpad('', 3, 'a'), rpad(NULL, 5, 'x')

query expect_native(rpad)
SELECT rpad('hi', 5, 'xy') FROM test_rpad

-- The string argument references a column but is a scalar for the whole batch when
-- every row takes the subquery branch (issue #7245). max(s) is 'é', which is not ASCII,
-- and the predicate holds for every row without being folded.
query expect_native(rpad)
SELECT rpad(IF(coalesce(len, 0) > -1000, (SELECT max(s) FROM test_rpad), s), len, 'xy') FROM test_rpad

query expect_native(rpad)
SELECT rpad(CASE WHEN coalesce(len, 0) > -1000 THEN (SELECT max(s) FROM test_rpad) ELSE s END, len, 'xy') FROM test_rpad

query expect_native(rpad)
SELECT rpad(IF(coalesce(len, 0) > -1000, (SELECT max(s) FROM test_rpad), s), len) FROM test_rpad

query expect_native(rpad)
SELECT rpad(IF(coalesce(len, 0) > -1000, (SELECT max(s) FROM test_rpad), s), 3, 'x') FROM test_rpad

query expect_native(rpad)
SELECT rpad(IF(coalesce(len, 0) > -1000, (SELECT max(s) FROM test_rpad WHERE len > 100), s), len, 'x') FROM test_rpad

-- Only some rows take the subquery branch, so the string argument stays an array.
query expect_native(rpad)
SELECT rpad(IF(len > 3, (SELECT max(s) FROM test_rpad), s), len, 'x') FROM test_rpad

-- A scalar subquery that returns no rows gives a NULL length (issue #7452).
query expect_native(rpad)
SELECT rpad(s, (SELECT max(len) FROM test_rpad WHERE len > 100)) FROM test_rpad

query expect_native(rpad)
SELECT rpad(s, (SELECT max(len) FROM test_rpad WHERE len > 100), 'x') FROM test_rpad

-- A scalar string with a NULL scalar length gives a NULL scalar.
query expect_native(rpad)
SELECT rpad(IF(coalesce(len, 0) > -1000, (SELECT max(s) FROM test_rpad), s), (SELECT max(len) FROM test_rpad WHERE len > 100), 'x') FROM test_rpad
