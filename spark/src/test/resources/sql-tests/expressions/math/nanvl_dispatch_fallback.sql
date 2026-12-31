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

-- With its serde disabled, sqrt has no native conversion, so the CASE that nanvl lowers to cannot be
-- built. The whole nanvl then runs through the codegen dispatcher instead of falling back to Spark.

-- Config: spark.comet.expression.Sqrt.enabled=false

statement
CREATE TABLE test_nanvl_dispatch_fallback(a double, b double) USING parquet

statement
INSERT INTO test_nanvl_dispatch_fallback VALUES (1.0, 4.0), (CAST('NaN' AS DOUBLE), 9.0), (NULL, 16.0), (CAST('NaN' AS DOUBLE), NULL)

query expect_dispatch(nanvl)
SELECT a, nanvl(a, sqrt(b)) FROM test_nanvl_dispatch_fallback
