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
-- Config: spark.comet.exec.sortMergeJoinWithJoinFilter.enabled=true
-- ConfigMatrix: spark.comet.exec.join.dynamicFilter.enabled=false,true

statement
CREATE TABLE merge_sales(k INT, qty BIGINT) USING parquet

statement
INSERT INTO merge_sales VALUES (0, 1), (1, 2), (2, 3), (3, 4), (3, 4), (4, 5), (5, 6), (NULL, 7)

statement
CREATE TABLE merge_stock(k INT, qty INT) USING parquet

statement
INSERT INTO merge_stock VALUES (2, 1), (3, 3), (4, 5), (5, 4), (NULL, 0)

statement
CREATE TABLE merge_dim(k INT, z INT) USING parquet

statement
INSERT INTO merge_dim VALUES (3, 10), (4, 11), (5, 12)

-- Both copies of key 3 survive. Key 4 fails the strict quantity comparison.
query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.k, r.qty, d.z
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.k

query expect_error_class(DIVIDE_BY_ZERO)
SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.k
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.k AND d.z DIV (5 - l.k) > 0

query expect_error_class(DIVIDE_BY_ZERO)
SELECT /*+ MERGE(l, r) BROADCAST(d) */ d.z DIV (5 - l.k)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.k

-- Every surviving row gives the same value regardless of which batch arrives first.
query
SELECT SUM(v) FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ d.z - l.k AS v
  FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN merge_dim d ON l.k = d.k
  LIMIT 1
) t

query expect_error_class(DIVIDE_BY_ZERO)
SELECT SUM(v) FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ d.z DIV (d.z - l.k - 7) AS v
  FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN merge_dim d ON l.k = d.k
  LIMIT 1
) t
