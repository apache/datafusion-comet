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

-- sequence() over dates and timestamps declares its elements not null. Padding, or a NULL item,
-- needs a nullable result.

-- Spark 3.5 refuses to write dates before 1582 without this.
-- Config: spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED

statement
CREATE TABLE test_ai_temporal(d date, pos int) USING parquet

statement
INSERT INTO test_ai_temporal VALUES (DATE'0001-01-01', 5), (DATE'9999-12-29', -5), (DATE'2024-02-28', 2), (DATE'1969-12-31', NULL), (NULL, 3)

query expect_native(array_insert)
SELECT d, pos, array_insert(sequence(d, date_add(d, 2)), pos, DATE'2024-01-01'), array_insert(sequence(d, date_add(d, 1)), 1, CAST(NULL AS DATE)) FROM test_ai_temporal

query expect_native(array_insert)
SELECT d, pos, array_insert(sequence(CAST(d AS TIMESTAMP), CAST(date_add(d, 2) AS TIMESTAMP), INTERVAL 1 DAY), pos, TIMESTAMP'2024-01-01 00:00:00') FROM test_ai_temporal

query expect_native(array_insert)
SELECT d, pos, array_insert(sequence(CAST(d AS TIMESTAMP_NTZ), CAST(date_add(d, 2) AS TIMESTAMP_NTZ), INTERVAL 1 DAY), pos, TIMESTAMP_NTZ'2024-01-01 00:00:00') FROM test_ai_temporal
