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

-- Arrays of every scalar type cross the Spark-to-Arrow conversion from Spark's Parquet reader.
-- A refused conversion leaves the operators above the scan on Spark and fails each query.

-- Config: spark.comet.scan.enabled=false
-- Config: spark.sql.adaptive.enabled=false
-- A small batch size makes each Spark batch fill several Arrow batches.
-- Config: spark.comet.batchSize=7
-- Config: spark.comet.convert.parquet.enabled=true
-- Config: spark.sql.parquet.enableNestedColumnVectorizedReader=true
-- Spark 3.5 refuses to write dates and timestamps before 1582 without these.
-- Config: spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED
-- Config: spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS
-- Config: spark.sql.session.timeZone=America/Los_Angeles
-- ConfigMatrix: spark.sql.parquet.enableVectorizedReader=false,true
-- Only the vectorized reader keeps dictionary-encoded values. The two row-reader runs repeat
-- each other.
-- ConfigMatrix: parquet.enable.dictionary=false,true

-- Spark writes the data, so Comet's own casts don't decide which values the test checks.
statement
SET spark.comet.enabled=false

statement
CREATE TABLE test_s2c_arrays(
  id int,
  bo array<boolean>,
  i8 array<tinyint>,
  i16 array<smallint>,
  i32 array<int>,
  i64 array<bigint>,
  f32 array<float>,
  f64 array<double>,
  dec array<decimal(38, 18)>,
  dec9 array<decimal(9, 2)>,
  dec18 array<decimal(18, 0)>,
  bin array<binary>,
  d array<date>,
  ts array<timestamp>,
  ntz array<timestamp_ntz>,
  str array<string>,
  st struct<xs: array<bigint>, ts: array<timestamp>, dec: array<decimal(18, 0)>, m: map<string, string>, n: int>,
  aos array<struct<ts: timestamp, dec: decimal(38, 18), s: string>>) USING parquet

-- Boundary values of each type.
statement
INSERT INTO test_s2c_arrays SELECT
  1,
  array(true, false),
  array(CAST(-128 AS tinyint), CAST(0 AS tinyint), CAST(127 AS tinyint)),
  array(CAST(-32768 AS smallint), CAST(32767 AS smallint)),
  array(-2147483648, 0, 2147483647),
  array(CAST('-9223372036854775808' AS bigint), 0L, 9223372036854775807L),
  array(CAST('NaN' AS float), CAST('-0.0' AS float), CAST('Infinity' AS float), CAST('-Infinity' AS float), CAST('1.4E-45' AS float), CAST('3.4028235E38' AS float), CAST('-3.4028235E38' AS float)),
  array(CAST('NaN' AS double), CAST('-0.0' AS double), CAST('-Infinity' AS double), CAST('Infinity' AS double), 4.9E-324D, 1.7976931348623157E308D, -1.7976931348623157E308D),
  array(CAST('99999999999999999999.999999999999999999' AS decimal(38, 18)), CAST('-99999999999999999999.999999999999999999' AS decimal(38, 18)), CAST('0.000000000000000001' AS decimal(38, 18))),
  array(CAST('9999999.99' AS decimal(9, 2)), CAST('-9999999.99' AS decimal(9, 2)), CAST('0.01' AS decimal(9, 2)), CAST(0 AS decimal(9, 2))),
  array(CAST('999999999999999999' AS decimal(18, 0)), CAST('-999999999999999999' AS decimal(18, 0)), CAST(0 AS decimal(18, 0))),
  array(X'', X'00FF7F80'),
  array(DATE'0001-01-01', DATE'1970-01-01', DATE'9999-12-31'),
  array(TIMESTAMP'0001-01-01 00:00:00', TIMESTAMP'1900-01-01 00:00:00', TIMESTAMP'1969-12-31 23:59:59.999999', TIMESTAMP'2024-03-10 02:30:00.123456', TIMESTAMP'2024-11-03 01:30:00', TIMESTAMP'9999-12-31 23:59:59.999999'),
  array(TIMESTAMP_NTZ'0001-01-01 00:00:00', TIMESTAMP_NTZ'1969-12-31 23:59:59.999999', TIMESTAMP_NTZ'2024-03-10 02:30:00', TIMESTAMP_NTZ'9999-12-31 23:59:59.999999'),
  array('', 'é', '東京', '데이터', '𝄞', 'a\u0000b'),
  named_struct('xs', array(1L, NULL, -1L), 'ts', array(TIMESTAMP'0001-01-01 00:00:00', NULL), 'dec', array(CAST('-999999999999999999' AS decimal(18, 0))), 'm', map('東京', 'é', 'k', NULL), 'n', 7),
  array(named_struct('ts', TIMESTAMP'0001-01-01 00:00:00', 'dec', CAST('99999999999999999999.999999999999999999' AS decimal(38, 18)), 's', '東京'), NULL)

-- NULL arrays. Spark fills the columns left out of the column list with NULL.
statement
INSERT INTO test_s2c_arrays (id) VALUES (2)

-- Empty arrays.
statement
INSERT INTO test_s2c_arrays SELECT
  3,
  CAST(array() AS array<boolean>),
  CAST(array() AS array<tinyint>),
  CAST(array() AS array<smallint>),
  CAST(array() AS array<int>),
  CAST(array() AS array<bigint>),
  CAST(array() AS array<float>),
  CAST(array() AS array<double>),
  CAST(array() AS array<decimal(38, 18)>),
  CAST(array() AS array<decimal(9, 2)>),
  CAST(array() AS array<decimal(18, 0)>),
  CAST(array() AS array<binary>),
  CAST(array() AS array<date>),
  CAST(array() AS array<timestamp>),
  CAST(array() AS array<timestamp_ntz>),
  CAST(array() AS array<string>),
  named_struct('xs', CAST(array() AS array<bigint>), 'ts', CAST(array() AS array<timestamp>), 'dec', CAST(array() AS array<decimal(18, 0)>), 'm', CAST(map() AS map<string, string>), 'n', NULL),
  CAST(array() AS array<struct<ts: timestamp, dec: decimal(38, 18), s: string>>)

-- Arrays holding only NULL elements.
statement
INSERT INTO test_s2c_arrays SELECT
  4,
  array(CAST(NULL AS boolean)),
  array(CAST(NULL AS tinyint)),
  array(CAST(NULL AS smallint)),
  array(CAST(NULL AS int), CAST(NULL AS int)),
  array(CAST(NULL AS bigint)),
  array(CAST(NULL AS float)),
  array(CAST(NULL AS double)),
  array(CAST(NULL AS decimal(38, 18))),
  array(CAST(NULL AS decimal(9, 2))),
  array(CAST(NULL AS decimal(18, 0))),
  array(CAST(NULL AS binary)),
  array(CAST(NULL AS date)),
  array(CAST(NULL AS timestamp)),
  array(CAST(NULL AS timestamp_ntz)),
  array(CAST(NULL AS string)),
  named_struct('xs', CAST(NULL AS array<bigint>), 'ts', array(CAST(NULL AS timestamp)), 'dec', CAST(NULL AS array<decimal(18, 0)>), 'm', CAST(NULL AS map<string, string>), 'n', 0),
  array(CAST(NULL AS struct<ts: timestamp, dec: decimal(38, 18), s: string>))

-- Many rows, with arrays past 64 elements (more than one word of null bits), some of them with
-- NULLs past element 64.
statement
INSERT INTO test_s2c_arrays SELECT
  CAST(id AS int),
  array(id % 2 = 0, NULL),
  array(CAST(id AS tinyint), NULL),
  array(CAST(id AS smallint), NULL),
  transform(sequence(1, CAST(id AS int)), x -> IF(x % 17 = 0, NULL, x * 3)),
  IF(id % 7 = 0, NULL, sequence(-id, id * 3)),
  array(CAST(id AS float) / 3, NULL),
  array(CAST(id AS double) / 7, NULL, CAST(-id AS double)),
  array(CAST(id AS decimal(38, 18)) / 3, NULL),
  array(CAST(id * 1.25 AS decimal(9, 2)), NULL),
  array(CAST(-id * 1000000000000 AS decimal(18, 0)), NULL),
  array(CAST(CAST(id AS string) AS binary), NULL),
  array(date_add(DATE'2000-02-28', CAST(id AS int)), NULL),
  array(timestamp_micros(id * 86400000000 + 1), NULL),
  array(CAST(timestamp_micros(id * 3600000000) AS timestamp_ntz), NULL),
  array(concat('値', CAST(id AS string)), NULL),
  IF(id % 9 = 0, NULL, named_struct('xs', IF(id % 5 = 0, NULL, sequence(0L, id)), 'ts', array(timestamp_micros(-id * 31536000000000)), 'dec', array(CAST(id AS decimal(18, 0))), 'm', map(concat('k', CAST(id AS string)), '値'), 'n', CAST(id AS int))),
  IF(id % 6 = 0, NULL, array(named_struct('ts', timestamp_micros(-id * 31536000000000), 'dec', CAST(id AS decimal(38, 18)) / 7, 's', concat('値', CAST(id AS string)))))
FROM range(5, 100)

statement
SET spark.comet.enabled=true

query
SELECT * FROM test_s2c_arrays ORDER BY id

query
SELECT id, i64, dec, dec9, dec18, ts FROM test_s2c_arrays WHERE id <> 2 AND size(i64) > 2 ORDER BY id

-- Group by a value computed from an array.
query
SELECT size(i64) AS n, count(*), sum(id), max(id) FROM test_s2c_arrays GROUP BY size(i64) ORDER BY n

-- Shuffle rows that carry arrays.
query
SELECT /*+ REPARTITION(3, id) */ id, i32, f32, d, ntz, st FROM test_s2c_arrays ORDER BY id

-- Run Comet's native hour and cast on the converted timestamp elements, in a timezone with DST.
query expect_native(hour, cast)
SELECT id, hour(t), CAST(t AS STRING) FROM test_s2c_arrays LATERAL VIEW explode(ts) e AS t ORDER BY id, t

query expect_native(hour, cast)
SELECT id, hour(n), CAST(n AS STRING) FROM test_s2c_arrays LATERAL VIEW explode(ntz) e AS n ORDER BY id, n

-- The same in a timezone whose offset is not a whole number of hours.
statement
SET spark.sql.session.timeZone=Asia/Kathmandu

query expect_native(hour, cast)
SELECT id, hour(t), CAST(t AS STRING) FROM test_s2c_arrays LATERAL VIEW explode(ts) e AS t ORDER BY id, t

-- Etc/UTC must behave like UTC.
statement
SET spark.sql.session.timeZone=Etc/UTC

query expect_native(hour, cast)
SELECT id, hour(t), CAST(t AS STRING) FROM test_s2c_arrays LATERAL VIEW explode(ts) e AS t ORDER BY id, t
