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

-- MaxSparkVersion: 3.5
-- ExcludeRules: org.apache.spark.sql.catalyst.optimizer.RemoveDispensableExpressions

statement
CREATE TABLE test_positive_native(i int, l long, f float, d double, dec decimal(38, 0)) USING parquet

statement
INSERT INTO test_positive_native VALUES
  (5, 5, 1.5, 1.5, 5),
  (-2147483648, -9223372036854775808, cast('NaN' as float), double('NaN'), -99999999999999999999999999999999999999),
  (2147483647, 9223372036854775807, cast('-Infinity' as float), -0.0D, 99999999999999999999999999999999999999),
  (NULL, NULL, NULL, NULL, NULL)

query expect_native(positive)
SELECT positive(i), +l, +f, +d, +dec FROM test_positive_native

-- intervals derived from numeric Parquet columns (#5060 blocks reading interval columns directly)
statement
CREATE TABLE test_positive_native_interval(a int, b int) USING parquet

statement
INSERT INTO test_positive_native_interval VALUES (1, 2), (-1, -2), (0, 0), (NULL, 1)

query expect_native(positive)
SELECT positive(make_ym_interval(a, b)), positive(make_dt_interval(a, b)), positive(make_interval(a, b))
FROM test_positive_native_interval
