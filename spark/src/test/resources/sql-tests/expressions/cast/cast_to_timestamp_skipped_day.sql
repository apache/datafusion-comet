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

-- Pacific/Apia crossed the date line and skipped all of 2011-12-30. Spark resolves a local time on
-- that day with the offset from before the gap.
-- Config: spark.sql.session.timeZone=Pacific/Apia

statement
CREATE TABLE test_skipped_day(s string, ntz timestamp_ntz) USING parquet

statement
INSERT INTO test_skipped_day SELECT s, CAST(s AS TIMESTAMP_NTZ) FROM VALUES
  ('2011-12-29 23:59:59'), ('2011-12-30 00:00:00'), ('2011-12-30 03:00:00'),
  ('2011-12-30 12:00:00.123456'), ('2011-12-30 23:59:59'), ('2011-12-31 00:00:00') AS v(s)

query expect_native(cast)
SELECT s, CAST(s AS TIMESTAMP), CAST(ntz AS TIMESTAMP) FROM test_skipped_day
