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

-- Low-scale decimals and BIGINT casts cannot round through DOUBLE and stay native.
query expect_native(cast)
SELECT cast(i as int), cast(b as bigint)
FROM test_cast_decimal_ansi WHERE id <= 5

-- High-precision/high-scale decimals to INT route through codegen dispatch on Spark < 4.5.
query expect_dispatch(cast)
SELECT cast(midpoint as int), cast(cast(s as decimal(18,7)) as int)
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
-- rounding through DOUBLE makes the outer cast overflow on Spark < 4.5.
query expect_error_class(CAST_OVERFLOW)
SELECT cast(cast(s as decimal(18,7)) as int) FROM test_cast_decimal_ansi WHERE id = 6

query expect_native(try_cast)
SELECT id, try_cast(i as int), try_cast(b as bigint) FROM test_cast_decimal_ansi

-- Issue #7866: ANSI and TRY_CAST decimal-to-INT/SMALLINT/TINYINT DOUBLE rounding on Spark < 4.5.
statement
CREATE TABLE test_cast_decimal_rounding(
  r decimal(20,10),
  r_short decimal(20,15),
  r_tiny decimal(20,17),
  i_hi decimal(20,10),
  h_lo decimal(20,15),
  h_hi decimal(20,15),
  t_lo decimal(20,17),
  t_hi decimal(20,17),
  d decimal(18,7),
  s string,
  arr array<decimal(20,10)>,
  st struct<a: decimal(20,15)>
) USING parquet

statement
INSERT INTO test_cast_decimal_rounding VALUES (
  1000000000.9999999999,
  1000.999999999999999,
  10.99999999999999999,
  2147483647.9999999999,
  -32768.999999999999999,
  32767.999999999999999,
  -128.99999999999999999,
  127.99999999999999999,
  -2147483648.9999999,
  '-2147483648.9999999',
  array(1000000000.9999999999),
  named_struct('a', 1000.999999999999999)
)

-- In-range expanded decimals round up through DOUBLE; Parquet DECIMAL(18,7) stays compact.
query expect_dispatch(cast)
SELECT cast(r as int), cast(r_short as smallint), cast(r_tiny as tinyint), cast(d as int)
FROM test_cast_decimal_rounding

-- The dispatcher reads decimals inside stored arrays and structs through their element getters,
-- which must keep them expanded for the DOUBLE rounding to apply.
query expect_dispatch(cast)
SELECT cast(arr as array<int>), cast(st as struct<a: smallint>) FROM test_cast_decimal_rounding

-- Upper and lower bounds overflow when the expanded decimal rounds past the target range.
query expect_error_class(CAST_OVERFLOW)
SELECT cast(i_hi as int) FROM test_cast_decimal_rounding

query expect_error_class(CAST_OVERFLOW)
SELECT cast(h_lo as smallint) FROM test_cast_decimal_rounding

query expect_error_class(CAST_OVERFLOW)
SELECT cast(h_hi as smallint) FROM test_cast_decimal_rounding

query expect_error_class(CAST_OVERFLOW)
SELECT cast(t_lo as tinyint) FROM test_cast_decimal_rounding

query expect_error_class(CAST_OVERFLOW)
SELECT cast(t_hi as tinyint) FROM test_cast_decimal_rounding

-- TRY_CAST follows the same DOUBLE rounding rules (in-range rounds, overflow becomes NULL).
query expect_dispatch(try_cast)
SELECT
  try_cast(r as int),
  try_cast(i_hi as int),
  try_cast(h_lo as smallint),
  try_cast(h_hi as smallint),
  try_cast(t_lo as tinyint),
  try_cast(t_hi as tinyint),
  try_cast(d as int)
FROM test_cast_decimal_rounding

query expect_dispatch(try_cast)
SELECT try_cast(cast(s as decimal(18,7)) as int) FROM test_cast_decimal_rounding

-- Cross-operator p <= 18 BigDecimal-backed decimal (avg produces DECIMAL(18,8) = 1000000000.99999999):
-- Spark keeps it expanded inside the fused stage and rounds to 1000000001; Comet passes it through
-- Arrow as a compact unscaled long and truncates to 1000000000.
statement
CREATE TABLE test_avg_decimal_rounding(d decimal(14,4)) USING parquet

statement
INSERT INTO test_avg_decimal_rounding
SELECT CASE WHEN id = 0 THEN CAST(1000000000.9999 AS DECIMAL(14,4))
            ELSE CAST(1000000001.0000 AS DECIMAL(14,4)) END
FROM range(10000)

query ignore(https://github.com/apache/datafusion-comet/issues/7930)
SELECT cast(avg(d) as int) FROM test_avg_decimal_rounding
