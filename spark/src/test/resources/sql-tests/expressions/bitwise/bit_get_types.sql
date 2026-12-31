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

-- ConfigMatrix: parquet.enable.dictionary=false,true

statement
CREATE TABLE test_bit_get_types(
  b tinyint,
  s smallint,
  i int,
  l bigint,
  b_pos int,
  s_pos int,
  i_pos int,
  l_pos int) USING parquet

-- Repeat each boundary row so parquet-mr uses dictionary encoding when enabled.
statement
INSERT INTO test_bit_get_types
SELECT /*+ COALESCE(1) */ b, s, i, l, b_pos, s_pos, i_pos, l_pos
FROM VALUES
  (0, 0, 0, 0, 0, 0, 0, 0),
  (1, 1, 1, 1, 0, 1, 1, 1),
  (-1, -1, -1, -1, 7, 15, 31, 63),
  (127, 32767, 2147483647, 9223372036854775807, 6, 14, 30, 62),
  (-128, -32768, -2147483648, -9223372036854775808, 7, 15, 31, 63),
  (42, 2222, 1111, 4294967293, 3, 10, 12, 31),
  (-42, -2222, -1111, 4294967294, 5, 11, 16, 32),
  (7, 17, 3333, 4294967295, 2, 4, 8, 31),
  (-7, -17, -3333, 4294967296, 7, 15, 31, 32),
  (8, 1024, 4096, 65536, 3, 10, 12, 16),
  (NULL, NULL, NULL, NULL, 0, 0, 0, 0),
  (11, 11, 11, 11, NULL, NULL, NULL, NULL)
AS input(b, s, i, l, b_pos, s_pos, i_pos, l_pos)
CROSS JOIN range(0, 4)

-- Boundary and interior literal positions across all integral types.
query
SELECT
  bit_get(b, 0), bit_get(b, 3), bit_get(b, 7),
  bit_get(s, 0), bit_get(s, 10), bit_get(s, 15),
  bit_get(i, 0), bit_get(i, 12), bit_get(i, 31),
  bit_get(l, 0), bit_get(l, 16), bit_get(l, 31), bit_get(l, 32), bit_get(l, 63)
FROM test_bit_get_types

-- Column positions, including NULL values, NULL positions, and a literal value.
query
SELECT
  bit_get(b, b_pos),
  bit_get(s, s_pos),
  bit_get(i, i_pos),
  bit_get(l, l_pos),
  bit_get(11, i_pos)
FROM test_bit_get_types
