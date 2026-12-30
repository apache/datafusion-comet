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

-- SPARK-58213: corr returns NULL when either column has zero variance
-- MinSparkVersion: 4.3
-- ConfigMatrix: spark.sql.ansi.enabled=false,true
-- ConfigMatrix: spark.sql.legacy.statisticalAggregate=false,true

statement
CREATE TABLE test_corr_zero_variance(x double, y double, grp string) USING parquet

statement
INSERT INTO test_corr_zero_variance VALUES (0.1, 0.0, 'const_x'), (0.1, 1.0, 'const_x'), (0.1, 2.0, 'const_x'), (0.0, 0.1, 'const_y'), (1.0, 0.1, 'const_y'), (2.0, 0.1, 'const_y'), (0.1, 0.1, 'const_both'), (0.1, 0.1, 'const_both'), (0.1, 1.0, 'nulls'), (NULL, 5.0, 'nulls'), (0.1, 3.0, 'nulls'), (1.0, 2.0, 'single'), (NULL, NULL, 'none'), (1.0, 1.0, 'uncorrelated'), (1.0, -1.0, 'uncorrelated'), (-1.0, 1.0, 'uncorrelated'), (-1.0, -1.0, 'uncorrelated'), (1e200, 0.1, 'overflow'), (-1e200, 0.1, 'overflow')

query
SELECT grp, corr(x, y), corr(y, x) FROM test_corr_zero_variance GROUP BY grp ORDER BY grp

query
SELECT corr(x, y), corr(y, x) FROM test_corr_zero_variance WHERE grp = 'const_x'

query
SELECT corr(x, y), corr(y, x) FROM test_corr_zero_variance WHERE grp = 'const_y'

query
SELECT corr(x, x) FROM test_corr_zero_variance WHERE grp = 'const_both'
