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

-- Before SPARK-60843, Spark rounds expanded decimals through DOUBLE for ANSI INT casts.
-- MaxSparkVersion: 4.4
-- Config: spark.sql.ansi.enabled=true

statement
CREATE TABLE test_cast_decimal_int_rounding(v decimal(20,10)) USING parquet

statement
INSERT INTO test_cast_decimal_int_rounding VALUES
  (-2147483648.9999997000),
  (-2147483647.9999999999),
  (NULL)

-- Both values return INT_MIN. The second would truncate to INT_MIN + 1 directly.
query expect_dispatch(cast)
SELECT cast(v as int) FROM test_cast_decimal_int_rounding

statement
INSERT INTO test_cast_decimal_int_rounding VALUES (-2147483648.9999999999)

-- DOUBLE rounds the last row to INT_MIN - 1, so the ANSI cast must fail.
query expect_error_class(CAST_OVERFLOW)
SELECT cast(v as int) FROM test_cast_decimal_int_rounding

query expect_native(cast)
SELECT cast(v as bigint) FROM test_cast_decimal_int_rounding

statement
SET spark.sql.ansi.enabled=false

query expect_native(cast)
SELECT cast(v as int) FROM test_cast_decimal_int_rounding
