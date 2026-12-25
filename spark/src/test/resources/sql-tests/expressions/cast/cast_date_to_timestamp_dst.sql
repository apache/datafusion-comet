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

-- Midnight resolution for CAST(date AS TIMESTAMP) and unix_timestamp(date) across UTC and DST transitions:
--   Etc/UTC: no DST transitions (plain Single path)
--   America/Toronto 1919-03-31: gap straddling midnight (atStartOfDay 00:30 vs NTZ atZone 01:00)
--   America/Sao_Paulo 2018-11-04: gap starting at midnight
--   Pacific/Apia 2011-12-30: full date skipped across the International Date Line
--   America/Havana 2020-11-01: repeated midnight overlap

-- ConfigMatrix: spark.sql.session.timeZone=Etc/UTC,America/Toronto,America/Sao_Paulo,Pacific/Apia,America/Havana

statement
CREATE TABLE test_date_dst(d DATE, ntz TIMESTAMP_NTZ) USING parquet

statement
INSERT INTO test_date_dst VALUES
  (DATE '1919-03-30', TIMESTAMP_NTZ '1919-03-30 00:00:00'),
  (DATE '1919-03-31', TIMESTAMP_NTZ '1919-03-31 00:00:00'),
  (DATE '1919-04-01', TIMESTAMP_NTZ '1919-04-01 00:00:00'),
  (DATE '2011-12-29', TIMESTAMP_NTZ '2011-12-29 00:00:00'),
  (DATE '2011-12-30', TIMESTAMP_NTZ '2011-12-30 00:00:00'),
  (DATE '2011-12-31', TIMESTAMP_NTZ '2011-12-31 00:00:00'),
  (DATE '2018-11-04', TIMESTAMP_NTZ '2018-11-04 00:00:00'),
  (DATE '2020-11-01', TIMESTAMP_NTZ '2020-11-01 00:00:00'),
  (NULL, NULL)

query expect_native(cast, equalto, hour)
SELECT
  d,
  CAST(d AS TIMESTAMP),
  CAST(ntz AS TIMESTAMP),
  CAST(d AS TIMESTAMP) = CAST(ntz AS TIMESTAMP),
  hour(CAST(d AS TIMESTAMP)),
  CAST(CAST(d AS TIMESTAMP) AS STRING)
FROM test_date_dst
ORDER BY d

query expect_native(unix_timestamp)
SELECT d, unix_timestamp(d)
FROM test_date_dst
ORDER BY d
