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

-- Zero-variance corr() raises DIVIDE_BY_ZERO under ANSI on Spark <= 4.2; Spark 4.3 (SPARK-58213)
-- returns NULL instead. Split from corr.sql for https://github.com/apache/datafusion-comet/issues/7919.
-- MaxSparkVersion: 4.2

statement
CREATE TABLE test_corr_const_4_2(y double, x double, grp string) USING parquet

statement
INSERT INTO test_corr_const_4_2 VALUES (0.0, 0.1, 'a'), (1.0, 0.1, 'a'), (2.0, 0.1, 'a'), (3.0, 0.1, 'a'), (4.0, 0.1, 'a'), (5.0, 0.1, 'a'), (1.0, 2.0, 'b'), (NULL, 3.0, 'c')

statement
SET spark.sql.ansi.enabled=true

query expect_error_class(DIVIDE_BY_ZERO)
SELECT corr(y, x) FROM test_corr_const_4_2 WHERE grp = 'a'

query expect_error_class(DIVIDE_BY_ZERO)
SELECT grp, corr(x, y) FROM test_corr_const_4_2 GROUP BY grp
