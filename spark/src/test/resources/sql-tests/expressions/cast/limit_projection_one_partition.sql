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

-- An input with one partition needs no shuffle, so the limit consumes the projection directly.
-- For LIMIT with OFFSET, Spark 3.5 plans that as a GlobalLimit with no LocalLimit below it.
-- Config: spark.sql.ansi.enabled=true
-- Config: spark.comet.exec.scalaUDF.codegen.enabled=true
-- Config: spark.comet.exec.range.enabled=true
-- OFFSET needs its limit + offset folded, while a failing conditional cast stays unfolded.
-- ConstantFolding: enabled
-- ConfigMatrix: spark.sql.adaptive.enabled=false,true

-- The cap includes the OFFSET prefix, but stops before the following invalid row.
query
SELECT parsed FROM (
  SELECT CAST(IF(id = 3, 'bad', CAST(id AS STRING)) AS INT) AS parsed
  FROM range(0, 5, 1, 1) LIMIT 2 OFFSET 1
) q WHERE parsed >= 0

query expect_error_class(CAST_INVALID_INPUT)
SELECT parsed FROM (
  SELECT CAST(IF(id = 3, 'bad', CAST(id AS STRING)) AS INT) AS parsed
  FROM range(0, 5, 1, 1) LIMIT 3 OFFSET 1
) q WHERE parsed >= 0
