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

-- Config: spark.sql.ansi.enabled=true
-- Config: spark.sql.adaptive.enabled=false
-- Config: spark.sql.autoBroadcastJoinThreshold=-1
-- Config: spark.sql.cbo.joinReorder.enabled=false
-- Config: spark.sql.shuffle.partitions=1
-- Config: spark.comet.batchSize=3
-- ConfigMatrix: spark.comet.exec.join.dynamicFilter.enabled=false,true

statement
CREATE TABLE merge_sales(k INT, qty BIGINT) USING parquet

statement
INSERT INTO merge_sales VALUES (0, 1), (1, 2), (2, 3), (3, 4), (3, 4), (4, 5), (5, 6), (NULL, 7)

statement
CREATE TABLE merge_stock(k INT, qty INT) USING parquet

statement
INSERT INTO merge_stock VALUES (2, 1), (3, 3), (4, 5), (4, 9), (5, 4), (NULL, 0)

statement
CREATE TABLE merge_dim(k INT, z INT) USING parquet

statement
INSERT INTO merge_dim VALUES (3, 10), (4, 11), (5, 12)

-- Both copies of key 3 survive. Key 4 fails the strict quantity comparison, and stock (4, 9)
-- exceeds the streamed max so the merge bound prunes it before sorting. Grouping on non-key
-- columns forces a native shuffle write above the join so pre-sort merge filtering runs.
query
SELECT qty, z, COUNT(*)
FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.k AS k, r.qty AS qty, d.z AS z
  FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN merge_dim d ON l.k = d.k
)
GROUP BY qty, z

query expect_error_class(DIVIDE_BY_ZERO)
SELECT z, COUNT(*)
FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ d.z AS z
  FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN merge_dim d ON l.k = d.k AND d.z DIV (5 - l.k) > 0
)
GROUP BY z

query expect_error_class(DIVIDE_BY_ZERO)
SELECT v, COUNT(*)
FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ d.z DIV (5 - l.k) AS v
  FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN merge_dim d ON l.k = d.k
)
GROUP BY v

-- Pre-sort filtering must stay off under both root and subquery limits.
-- Dropping c = 9 before the sort would pack c = 5 into the first batch of 3
-- and trigger DIVIDE_BY_ZERO before LIMIT 1 stops.
statement
CREATE TABLE lim_sales(k INT, c INT, qty INT) USING parquet

statement
INSERT INTO lim_sales VALUES (1, 1, 1), (1, 9, 1), (2, 2, 1), (3, 5, 1)

statement
CREATE TABLE lim_stock(k INT, qty INT) USING parquet

statement
INSERT INTO lim_stock VALUES (1, 0), (2, 0), (3, 0)

statement
CREATE TABLE lim_dim(c INT) USING parquet

statement
INSERT INTO lim_dim VALUES (1), (2), (5)

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ 100 DIV (5 - l.c)
FROM lim_sales l JOIN lim_stock r ON l.k = r.k AND r.qty < l.qty
JOIN lim_dim d ON l.c = d.c
LIMIT 1

query
SELECT v, COUNT(*) FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ 100 DIV (5 - l.c) AS v
  FROM lim_sales l JOIN lim_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN lim_dim d ON l.c = d.c
  LIMIT 1
) t
GROUP BY v
