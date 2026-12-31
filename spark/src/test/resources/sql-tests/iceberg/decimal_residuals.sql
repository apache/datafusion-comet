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

-- The Iceberg Spark runtime used by the Spark 4.2 profile is binary-incompatible.
-- MaxSparkVersion: 4.1
-- Config: spark.sql.catalog.test_cat=org.apache.iceberg.spark.SparkCatalog
-- Config: spark.sql.catalog.test_cat.type=hadoop
-- Config: spark.sql.catalog.test_cat.warehouse=/tmp/comet-iceberg-sql-test
-- Config: spark.comet.scan.icebergNative.enabled=true
-- ConstantFolding: enabled

statement
DROP TABLE IF EXISTS test_cat.db.decimal_residuals

statement
CREATE TABLE test_cat.db.decimal_residuals (
  id INT,
  d9 DECIMAL(9, 2),
  d18 DECIMAL(18, 2),
  d38 DECIMAL(38, 2)
) USING iceberg

statement
INSERT INTO test_cat.db.decimal_residuals
SELECT /*+ COALESCE(1) */ * FROM VALUES
  (1, -9999999.99, -9999999999999999.99, -999999999999999999999999999999999999.99),
  (2, -123.45, -123.45, -123.45),
  (3, -0.10, -0.10, -0.10),
  (4, 0.00, 0.00, 0.00),
  (5, 0.05, 0.05, 0.05),
  (5, 0.05, 0.05, 0.05),
  (6, 0.10, 0.10, 0.10),
  (7, 123.45, 123.45, 123.45),
  (8, 9999999.99, 9999999999999999.99, 999999999999999999999999999999999999.99),
  (9, NULL, NULL, NULL) AS v(id, d9, d18, d38)

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d9 > 0 AND d9 <= 0.10

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d18 < 0 AND d18 >= -0.10

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d38 BETWEEN -0.10 AND 0.10

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d9 IN (-123.45, 0.00, 123.45)

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d18 IN (-123.45, 0.00, 123.45)

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d38 IN (-123.45, 0.00, 123.45)

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d18 != 0.00 AND d18 BETWEEN -0.10 AND 0.10

query
SELECT * FROM test_cat.db.decimal_residuals WHERE NOT (d9 < 0 OR d9 > 0.10)

query
SELECT * FROM test_cat.db.decimal_residuals
WHERE d38 BETWEEN -0.10 AND -0.05 OR d38 BETWEEN 0.05 AND 0.10

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d9 = 123.45

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d38 = CAST(123.450 AS DECIMAL(38, 2))

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d38 = 123.450

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d9 IN (-9999999.99, 9999999.99)

query
SELECT * FROM test_cat.db.decimal_residuals
WHERE d18 IN (-9999999999999999.99, 9999999999999999.99)

query
SELECT * FROM test_cat.db.decimal_residuals
WHERE d38 IN (-999999999999999999999999999999999999.99, 999999999999999999999999999999999999.99)

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d9 IS NULL OR d18 IS NULL OR d38 IS NULL

query
SELECT * FROM test_cat.db.decimal_residuals WHERE d9 IS NOT NULL AND d18 IS NOT NULL AND d38 IS NOT NULL

statement
DROP TABLE test_cat.db.decimal_residuals
