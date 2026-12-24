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
CREATE TABLE test_contains(s string, sub string) USING parquet

statement
INSERT INTO test_contains VALUES
  ('hello world', 'world'), ('hello', ''), ('', ''), ('hello', 'xyz'),
  ('café猫', 'é猫'), ('CAFÉ', 'é'), (NULL, 'a'), ('hello', NULL)

query expect_native(contains)
SELECT contains(s, sub) FROM test_contains

-- column + literal
query expect_native(contains)
SELECT contains(s, 'world'), contains(s, 'é'), contains(s, '') FROM test_contains

-- literal + column
query expect_native(contains)
SELECT contains('hello world', sub) FROM test_contains

-- literal + literal
query
SELECT contains('hello world', 'world'), contains('hello', 'xyz'), contains('', ''), contains(NULL, 'a')

-- Spark lowers two binary operands to a static call to ByteArrayMethods.contains.
statement
CREATE TABLE test_contains_binary(b binary, sub binary) USING parquet

statement
INSERT INTO test_contains_binary VALUES
  (X'00FF01', X'FF'), (X'0100', X'00FF'), (X'', X''), (X'FF', X'FFFF'),
  (NULL, X'00'), (X'01', NULL)

query expect_native(staticinvoke)
SELECT contains(b, sub), contains(b, X'FF'), contains(b, X''), contains(X'00FF01', sub)
FROM test_contains_binary
