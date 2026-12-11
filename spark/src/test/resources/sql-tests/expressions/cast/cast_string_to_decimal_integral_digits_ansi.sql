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

-- The first two queries cast long fractions to decimal with ANSI off and then on.
-- The remaining queries run with ANSI on and check Spark's 38 integral-digit limit.
-- Spark rejects a string over that limit as soon as it parses it, before checking it against the
-- target type, so the error is NUMERIC_OUT_OF_SUPPORTED_RANGE whatever the target type. A string
-- with up to 38 integral digits that does not fit the target type raises
-- NUMERIC_VALUE_OUT_OF_RANGE instead. With spark.sql.legacy.allowNegativeScaleOfDecimal Spark
-- skips the limit, and the same strings fail the second way.
-- cast_string_to_decimal_integral_digits.sql has the results without ANSI mode.
-- https://github.com/apache/datafusion-comet/issues/7188

-- Config: spark.sql.ansi.enabled=false

statement
CREATE TABLE test_cast_str_dec_digits_ansi(id int, s string) USING parquet

-- ids 1 to 7 have more than 38 integral digits: an exponent that adds them, 39 digits that fit an
-- i128 and 40 that do not, a fraction after 40 digits, and leading zeros that do not count.
-- ids 8 and 9 have more than 38 fractional digits.
-- ids 10 to 15 are within the limit.
-- For ids 16 to 18 the exponent makes the 39th fractional digit the rounding digit at scale 2.
-- The values are 0.999... (carry), -0.005 (tie) and 0.124555 (below the tie).
-- ids 20 to 23 are zeros with a large exponent. Without the setting the result depends on whether
-- Spark has SPARK-60118, so they are only queried after it.
statement
INSERT INTO test_cast_str_dec_digits_ansi VALUES
  (1, '6E+38'),
  (2, '100000000000000000000000000000000000000'),
  (3, '1000000000000000000000000000000000000000'),
  (4, '-1.5e50'),
  (5, '9999999999999999999999999999999999999999.5'),
  (6, '0.1e40'),
  (7, '000000000000000000000000000000000000000000000000001e38'),
  (8, concat('1.', repeat('0', 50))),
  (9, concat('0.', repeat('0', 40), '1')),
  (10, '12345678901'),
  (11, '99999999999999999999999999999999999999'),
  (12, '1.5'),
  (13, '-12'),
  (14, '1e-50'),
  (15, NULL),
  (16, concat('0.', repeat('0', 36), repeat('9', 40), 'e36')),
  (17, concat('-0.', repeat('0', 36), '005e36')),
  (18, concat('0.', repeat('0', 36), '124555e36')),
  (20, '0e38'),
  (21, '0E+73'),
  (22, '+0e83'),
  (23, '0e5887677')

-- More than 38 fractional digits can round to a value within the target precision in both modes.
query expect_native(cast)
SELECT id, cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi
WHERE id IN (8, 9, 16, 17, 18) ORDER BY id

statement
SET spark.sql.ansi.enabled=true

query expect_native(cast)
SELECT id, cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi
WHERE id IN (8, 9, 16, 17, 18) ORDER BY id

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 1

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 2

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 3

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 4

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 5

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 6

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 7

-- the target type does not change the error, even one that is as wide as a decimal can be
query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(38,10)) FROM test_cast_str_dec_digits_ansi WHERE id = 1

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(38,0)) FROM test_cast_str_dec_digits_ansi WHERE id = 2

query expect_error(NUMERIC_OUT_OF_SUPPORTED_RANGE)
SELECT cast(s as decimal(38,38)) FROM test_cast_str_dec_digits_ansi WHERE id = 3

-- within the limit but too large for the target type
query expect_error(NUMERIC_VALUE_OUT_OF_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 10

query expect_error(NUMERIC_VALUE_OUT_OF_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 11

-- within the limit and within the target type, including 38 nines
query
SELECT id, cast(s as decimal(38,0)) FROM test_cast_str_dec_digits_ansi
WHERE id IN (11, 12, 13, 14, 15) ORDER BY id

-- try_cast suppresses both errors
query
SELECT id, try_cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi
WHERE id < 20 ORDER BY id

-- With the setting Spark skips the limit, so a string with too many integral digits is an
-- ordinary value that is too large for the target type. A zero with a large exponent is zero.
statement
SET spark.sql.legacy.allowNegativeScaleOfDecimal=true

query expect_error(NUMERIC_VALUE_OUT_OF_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 2

query expect_error(NUMERIC_VALUE_OUT_OF_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 3

query expect_error(NUMERIC_VALUE_OUT_OF_RANGE)
SELECT cast(s as decimal(38,0)) FROM test_cast_str_dec_digits_ansi WHERE id = 2

query expect_error(NUMERIC_VALUE_OUT_OF_RANGE)
SELECT cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi WHERE id = 10

query
SELECT id, try_cast(s as decimal(10,2)) FROM test_cast_str_dec_digits_ansi
WHERE id IN (2, 12, 13, 14, 15, 20, 21, 22, 23) ORDER BY id

query
SELECT id, cast(s as decimal(10,2)), cast(s as decimal(38,10)) FROM test_cast_str_dec_digits_ansi
WHERE id IN (12, 13, 14, 15, 20, 21, 22, 23) ORDER BY id
