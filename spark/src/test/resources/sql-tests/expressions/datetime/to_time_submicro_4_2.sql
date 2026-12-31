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

-- Split from to_time.sql: Spark 4.1-4.2 truncates >6 fractional digits to microseconds while
-- Spark 4.3 (SPARK-57551) preserves nanosecond TIME precision.
-- https://github.com/apache/datafusion-comet/issues/7921
-- MinSparkVersion: 4.1
-- MaxSparkVersion: 4.2
-- Config: spark.sql.timeType.enabled=true

statement
CREATE TABLE test_to_time_submicro(s STRING) USING parquet

statement
INSERT INTO test_to_time_submicro VALUES
  ('00:00:00.1234567'),
  ('12:30:45.123456789'),
  ('12:30:45.1234567891')

query spark_answer_only
SELECT s, to_time(s) FROM test_to_time_submicro ORDER BY s

query
SELECT to_time(s), try_to_time(s) FROM test_to_time_submicro

query
SELECT extract(second from to_time(s)), extract(second from try_to_time(s)) FROM test_to_time_submicro

query
SELECT to_time('00:00:00.1234567')
