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

-- Spark pushes each conjunct separately and Iceberg ANDs them left to right, so the residual
-- nests as deep as the filter is long (https://github.com/apache/datafusion-comet/issues/7949).
-- CometIcebergNativeScanSuite checks that such a residual converts, and covers OR.

-- No Iceberg spark-runtime is published for Spark 4.2 yet, and the 4.0 runtime the build reuses
-- is binary-incompatible with it. See https://github.com/apache/datafusion-comet/issues/4969.
-- MaxSparkVersion: 4.1

-- Config: spark.sql.catalog.test_cat=org.apache.iceberg.spark.SparkCatalog
-- Config: spark.sql.catalog.test_cat.type=hadoop
-- Config: spark.sql.catalog.test_cat.warehouse=/tmp/comet-iceberg-sql-test
-- Config: spark.comet.scan.icebergNative.enabled=true

statement
DROP TABLE IF EXISTS test_cat.db.long_residual_chain

statement
CREATE TABLE test_cat.db.long_residual_chain (id INT) USING iceberg

-- One file, so file statistics cannot skip the rows that the filter has to reject.
statement
INSERT INTO test_cat.db.long_residual_chain
SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (110), (NULL) AS v(id)

query
SELECT id FROM test_cat.db.long_residual_chain
WHERE id < 101 AND id < 102 AND id < 103 AND id < 104 AND id < 105 AND id < 106 AND id < 107
  AND id < 108 AND id < 109 AND id < 110 AND id < 111 AND id < 112 AND id < 113 AND id < 114
  AND id < 115 AND id < 116 AND id < 117 AND id < 118 AND id < 119 AND id < 120 AND id < 121
  AND id < 122 AND id < 123 AND id < 124 AND id < 125 AND id < 126 AND id < 127 AND id < 128
  AND id < 129 AND id < 130 AND id < 131 AND id < 132 AND id < 133 AND id < 134 AND id < 135
  AND id < 136 AND id < 137 AND id < 138 AND id < 139 AND id < 140 AND id < 141 AND id < 142
  AND id < 143 AND id < 144 AND id < 145 AND id < 146 AND id < 147 AND id < 148 AND id < 149
  AND id < 150 AND id < 151 AND id < 152 AND id < 153 AND id < 154 AND id < 155 AND id < 156
  AND id < 157 AND id < 158 AND id < 159 AND id < 160 AND id < 161 AND id < 162 AND id < 163
  AND id < 164

statement
DROP TABLE test_cat.db.long_residual_chain
