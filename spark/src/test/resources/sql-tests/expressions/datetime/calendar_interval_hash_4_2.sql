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

-- Split from calendar_interval.sql: Spark 4.3 (SPARK-58236) fixed hash/xxhash64 codegen to
-- include CalendarInterval.days. https://github.com/apache/datafusion-comet/issues/7921
-- MaxSparkVersion: 4.2
-- Config: spark.comet.exec.localTableScan.enabled=true
-- Config: spark.comet.shuffle.mode=native

-- Exact column-based repro from #5059.
query
SELECT
  hash(make_interval(y, m, 0, d, h, 0, 0)),
  xxhash64(make_interval(y, m, 0, d, h, 0, 0))
FROM VALUES
  (1, 2, 1, 2),
  (0, 0, 0, 0),
  (-1, -2, -1, -2)
AS t(y, m, d, h)

-- Field-only values, nulls, seed chaining, and recursive array/struct hashing.
query
SELECT
  hash(c),
  xxhash64(c),
  hash(c, 1),
  hash(c, 0),
  hash(c, n),
  xxhash64(c, 1),
  xxhash64(c, 0),
  xxhash64(c, n),
  hash(array(c)),
  xxhash64(array(c)),
  hash(struct(c)),
  xxhash64(struct(c))
FROM (
  SELECT * FROM VALUES
    (1, make_interval(0, 0, 0, 0, 0, 0, 0)),
    (2, make_interval(0, 1, 0, 0, 0, 0, 0)),
    (3, make_interval(0, 0, 0, 1, 0, 0, 0)),
    (4, make_interval(0, 0, 0, 2, 0, 0, 0)),
    (5, make_interval(0, 0, 0, 0, 0, 0, 0.000001)),
    (6, make_interval(1, 2, 3, 4, 5, 6, 7.008009)),
    (7, make_interval(-1, -2, -3, -4, -5, -6, -7.008009)),
    (8, CAST(NULL AS INTERVAL))
  AS t(n, c)
  DISTRIBUTE BY n
)
