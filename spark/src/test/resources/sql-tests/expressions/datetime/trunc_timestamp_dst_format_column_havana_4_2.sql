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

-- Split from trunc_timestamp_dst_format_column.sql: Spark 4.3 (SPARK-56769) resolves
-- America/Havana's repeated 2020-11-01 00:00 DST fall-back midnight differently for MONTH.
-- https://github.com/apache/datafusion-comet/issues/7921
-- MaxSparkVersion: 4.2
-- Config: spark.comet.expression.TruncTimestamp.allowIncompatible=true
-- Config: spark.sql.parquet.int96RebaseModeInWrite=CORRECTED
-- Config: spark.sql.session.timeZone=America/Havana

statement
CREATE TABLE test_trunc_fmt_havana_ts(ts timestamp) USING parquet

statement
INSERT INTO test_trunc_fmt_havana_ts VALUES
  (timestamp('2020-11-01T04:30:00Z')),
  (timestamp('2020-11-01T05:30:00Z')),
  (timestamp('2020-11-15T12:00:00Z')),
  (NULL)

statement
CREATE TABLE test_trunc_fmt_havana_unit(fmt string) USING parquet

statement
INSERT INTO test_trunc_fmt_havana_unit VALUES
  ('YEAR'), ('yyyy'), ('YY'), ('QUARTER'), ('MONTH'), ('mon'), ('MM'), ('WEEK'), ('DAY'), ('dd'),
  ('HOUR'), ('MINUTE'), ('SECOND'), ('MILLISECOND'), ('MICROSECOND'), (NULL)

statement
CREATE TABLE test_trunc_fmt_havana(ts timestamp, fmt string) USING parquet

statement
INSERT INTO test_trunc_fmt_havana SELECT ts, fmt FROM test_trunc_fmt_havana_ts CROSS JOIN test_trunc_fmt_havana_unit

query expect_native(date_trunc)
SELECT ts, fmt, date_trunc(fmt, ts) FROM test_trunc_fmt_havana ORDER BY ts, fmt
