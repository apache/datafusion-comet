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

-- Other element types: strings, decimals, timestamps, and nested arrays, where elements and
-- values that hold NULLs compare equal only when their NULLs line up
statement
CREATE TABLE test_array_remove_types(
  s array<string>, s_val string,
  d array<decimal(10, 2)>, d_val decimal(10, 2),
  t array<timestamp>, t_val timestamp,
  ai array<array<int>>, ai_val array<int>,
  as_ array<array<string>>, as_val array<string>) USING parquet

statement
INSERT INTO test_array_remove_types VALUES
  (array('a', 'b', 'a', NULL), 'a',
   array(1.25, 2.50, 1.25), 1.25,
   array(timestamp '2024-01-01 00:00:00', timestamp '2024-01-02 00:00:00'), timestamp '2024-01-01 00:00:00',
   array(array(1, 2), array(3), array(1, 2), NULL), array(1, 2),
   array(array('x'), array('y', NULL), array('y', NULL)), array('y', NULL)),
  (array('', 'é', ''), '',
   array(0.00, -0.00), 0.00,
   array(NULL), timestamp '2024-01-01 00:00:00',
   array(array(1, NULL), array(1)), array(1, NULL),
   array(array(), array('z')), array()),
  (array('a'), NULL,
   array(1.00), NULL,
   NULL, NULL,
   array(array(1)), NULL,
   NULL, array('z')),
  (NULL, 'a',
   NULL, 1.00,
   array(timestamp '2024-01-03 00:00:00'), timestamp '2024-01-04 00:00:00',
   NULL, array(1),
   array(array('x')), array('x'))

query
SELECT array_remove(s, s_val), array_remove(d, d_val), array_remove(t, t_val),
  array_remove(ai, ai_val), array_remove(as_, as_val)
FROM test_array_remove_types

query
SELECT array_remove(s, 'a'), array_remove(ai, array(1, 2)), array_remove(as_, array('y', NULL))
FROM test_array_remove_types
