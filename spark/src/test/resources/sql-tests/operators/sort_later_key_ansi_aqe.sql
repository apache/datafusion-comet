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

-- sort_later_key_ansi.sql with adaptive execution on, and with a hash exchange beneath the sort.
-- An exchange that partitions by the later key computed it for every row, so the sort stays in
-- Comet (https://github.com/apache/datafusion-comet/issues/7470).

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.sql.adaptive.enabled=true

statement
CREATE TABLE ps_aqe(a int, b int) USING parquet

statement
INSERT INTO ps_aqe SELECT /*+ REPARTITION(1) */ * FROM VALUES
  (1, 2), (2, 5), (3, 4), (4, 7), (5, 9) AS t(a, b)

query
SELECT a, b FROM ps_aqe DISTRIBUTE BY b + 1 SORT BY a, b + 1

query
SELECT a, b FROM ps_aqe ORDER BY a, b + 1

-- The exchange partitions by another expression, so b + 1 is still skipped by Spark's sort
query expect_fallback(can fail on rows that Spark's ordering skips)
SELECT a, b FROM ps_aqe DISTRIBUTE BY a SORT BY a, b + 1
