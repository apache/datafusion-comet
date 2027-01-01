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

-- Spark keeps empty str_to_map pairs as an empty key with a NULL value, and repeated empty
-- pairs are duplicate keys. Comet's native kernel drops them, so str_to_map routes through the
-- JVM codegen dispatcher by default.

query
SELECT str_to_map('a:1,,b:2')

query
SELECT str_to_map('a:1,b:2,')

query expect_error_class(DUPLICATED_MAP_KEY)
SELECT str_to_map(',')

statement
CREATE TABLE test_str_to_map_empty_pairs(s STRING) USING parquet

statement
INSERT INTO test_str_to_map_empty_pairs VALUES
  ('a:1,,b:2'),
  (',a:1'),
  ('a:1,b:2,'),
  (''),
  (NULL)

query
SELECT str_to_map(s) FROM test_str_to_map_empty_pairs
