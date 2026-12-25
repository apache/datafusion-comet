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
CREATE TABLE test_find_in_set(needle STRING, items STRING) USING parquet

statement
INSERT INTO test_find_in_set VALUES
  ('b', 'a,b,b'),
  ('a', 'a,b,c'),
  ('z', 'a,b,c'),
  ('ab', 'abc,b,ab'),
  ('a,b', 'a,b,c'),
  ('a,b', 'a,b'),
  ('A', 'a,b,c'),
  ('b', 'a, b,c'),
  ('', ''),
  ('', ',a'),
  ('', 'a,,b'),
  ('', 'a,b,'),
  ('日本', 'é,日本'),
  ('NaN', '0,NaN'),
  (NULL, 'a,b,c'),
  ('b', NULL)

query expect_native(find_in_set)
SELECT needle, items, find_in_set(needle, items) FROM test_find_in_set

query expect_native(find_in_set)
SELECT needle, items, find_in_set(needle, 'a,b,c'), find_in_set('b', items), find_in_set('a,b', items)
FROM test_find_in_set
