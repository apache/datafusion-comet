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

-- Config: spark.sql.ansi.enabled=true
-- ConfigMatrix: parquet.enable.dictionary=false,true

statement
CREATE TABLE test_cast_decimal_ansi(
  id int, i decimal(11,1), b decimal(20,1), midpoint decimal(32,22), s string
) USING parquet

-- In the midpoint column, row 6 is exactly half a DOUBLE ulp above INT_MIN - 1
-- and rounds to that integer. Row 2 is one unit at scale 22 closer to zero and fits.
statement
INSERT INTO test_cast_decimal_ansi VALUES
  (1, -2147483648.0, -9223372036854775808.0, NULL, NULL),
  (2, -2147483648.5, -9223372036854775808.5, -2147483648.9999997615814208984374, '-2147483648.9999997'),
  (3, 2147483647.0, 9223372036854775807.0, NULL, NULL),
  (4, -32768.0, NULL, NULL, NULL),
  (5, -128.0, NULL, NULL, NULL),
  (6, -2147483649.0, -9223372036854775809.0, -2147483648.9999997615814208984375, '-2147483648.9999999'),
  (7, 2147483648.0, 9223372036854775808.0, NULL, NULL)

query expect_native(cast)
SELECT cast(i as int), cast(b as bigint), cast(midpoint as int),
       cast(cast(s as decimal(18,7)) as int)
FROM test_cast_decimal_ansi WHERE id <= 5

query expect_native(cast)
SELECT cast(i as smallint) FROM test_cast_decimal_ansi WHERE id = 4

query expect_native(cast)
SELECT cast(i as tinyint) FROM test_cast_decimal_ansi WHERE id = 5

-- Check each end separately so one overflow cannot mask a missing check at the other end.
query expect_error_class(CAST_OVERFLOW)
SELECT cast(i as int) FROM test_cast_decimal_ansi WHERE id = 6

query expect_error_class(CAST_OVERFLOW)
SELECT cast(i as int) FROM test_cast_decimal_ansi WHERE id = 7

query expect_error_class(CAST_OVERFLOW)
SELECT cast(b as bigint) FROM test_cast_decimal_ansi WHERE id = 6

query expect_error_class(CAST_OVERFLOW)
SELECT cast(b as bigint) FROM test_cast_decimal_ansi WHERE id = 7

query expect_error_class(CAST_OVERFLOW)
SELECT cast(midpoint as int) FROM test_cast_decimal_ansi WHERE id = 6

-- Parsing the string keeps Spark's decimal expanded even at precision 18, so
-- rounding through DOUBLE makes the outer cast overflow.
query expect_error_class(CAST_OVERFLOW)
SELECT cast(cast(s as decimal(18,7)) as int) FROM test_cast_decimal_ansi WHERE id = 6

query expect_native(try_cast)
SELECT id, try_cast(i as int), try_cast(b as bigint) FROM test_cast_decimal_ansi
