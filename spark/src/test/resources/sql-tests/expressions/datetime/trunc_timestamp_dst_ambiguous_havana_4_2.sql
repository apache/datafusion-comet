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

-- Split from trunc_timestamp_dst_ambiguous.sql: Spark 4.3 (SPARK-56769) resolves America/Havana's
-- repeated 2020-11-01 00:00 DST fall-back midnight differently for MONTH truncation.
-- https://github.com/apache/datafusion-comet/issues/7921
-- MaxSparkVersion: 4.2
-- Config: spark.comet.expression.TruncTimestamp.allowIncompatible=true
-- Config: spark.sql.parquet.int96RebaseModeInWrite=CORRECTED
-- Config: spark.sql.session.timeZone=America/Havana

statement
CREATE TABLE test_trunc_ambiguous_havana(ts timestamp) USING parquet

statement
INSERT INTO test_trunc_ambiguous_havana VALUES
  (timestamp('2020-11-15T12:00:00Z')),
  (NULL)

query
SELECT
  ts,
  date_trunc('YEAR', ts),
  date_trunc('QUARTER', ts),
  date_trunc('MONTH', ts),
  date_trunc('WEEK', ts),
  date_trunc('DAY', ts),
  date_trunc('HOUR', ts),
  date_trunc('MINUTE', ts),
  date_trunc('SECOND', ts),
  date_trunc('MILLISECOND', ts),
  date_trunc('MICROSECOND', ts)
FROM test_trunc_ambiguous_havana
ORDER BY ts
