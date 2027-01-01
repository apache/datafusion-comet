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
INSERT INTO merge_stock VALUES (2, 1), (3, 3), (4, 5), (4, 9), (5, 4), (5, 6), (NULL, 0)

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

-- Join the dimension on the preserved key so unmatched rows remain visible.
query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.qty, r.qty, d.z, COUNT(*)
FROM merge_sales l LEFT OUTER JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY l.qty, r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.qty, r.qty, d.z, COUNT(*)
FROM merge_sales l RIGHT OUTER JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON r.k = d.k
GROUP BY l.qty, r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.qty, r.qty, d.z, COUNT(*)
FROM merge_sales l FULL OUTER JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON COALESCE(l.k, r.k) = d.k
GROUP BY l.qty, r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ l.qty, d.z, COUNT(*)
FROM merge_sales l LEFT SEMI JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY l.qty, d.z

query
SELECT /*+ BROADCAST(d) */ a.qty, d.z, COUNT(*)
FROM (
  SELECT l.k, l.qty FROM merge_sales l
  WHERE NOT EXISTS (SELECT /*+ MERGE(r) */ 1 FROM merge_stock r WHERE l.k = r.k AND r.qty < l.qty)
) a
JOIN merge_dim d ON a.k = d.k
GROUP BY a.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND l.qty > r.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

-- Stock (5, 6) equals the streamed maximum and must survive both inclusive forms.
query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty <= l.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND l.qty >= r.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND l.qty < r.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

-- Stream INT quantities and buffer BIGINT quantities.
query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_stock l JOIN merge_sales r ON l.k = r.k AND r.qty >= l.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

-- The dimension z values are disjoint from the sales keys.
query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.k, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.z
GROUP BY r.qty, d.k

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

-- Neither streamed extreme fits in the buffered INT column.
statement
INSERT INTO merge_sales VALUES (3, 2147483648L), (5, -2147483649L)

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty < l.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

query
SELECT /*+ MERGE(l, r) BROADCAST(d) */ r.qty, d.z, COUNT(*)
FROM merge_sales l JOIN merge_stock r ON l.k = r.k AND r.qty > l.qty
JOIN merge_dim d ON l.k = d.k
GROUP BY r.qty, d.z

-- Use one file so the first batch contains a match. If c = 9 arrived alone
-- first, the filter would keep it to preserve a nonempty stream.
statement
CREATE TABLE lim_sales(k INT, c INT, qty INT) USING parquet

statement
INSERT INTO lim_sales SELECT /*+ COALESCE(1) */ * FROM VALUES
  (1, 1, 1), (1, 9, 1), (2, 2, 1), (3, 5, 1) AS t(k, c, qty)

statement
CREATE TABLE lim_stock(k INT, qty INT) USING parquet

statement
INSERT INTO lim_stock VALUES (1, 0), (2, 0), (3, 0)

statement
CREATE TABLE lim_dim(c INT) USING parquet

statement
INSERT INTO lim_dim VALUES (1), (2), (5)

statement
CREATE TABLE lim_quotient(v BIGINT) USING parquet

statement
INSERT INTO lim_quotient VALUES (25), (33)

-- The join key must be evaluated before LIMIT 1. Dropping c = 9 before the
-- merge sort would pull c = 5 into the first batch and raise DIVIDE_BY_ZERO.
query
SELECT /*+ MERGE(l, r) BROADCAST(d, e) */ e.v
FROM lim_sales l JOIN lim_stock r ON l.k = r.k AND r.qty < l.qty
JOIN lim_dim d ON l.c = d.c
JOIN lim_quotient e ON 100 DIV (5 - l.c) = e.v
LIMIT 1

-- Check Spark result parity for a subquery limit below a shuffle.
query
SELECT v, COUNT(*) FROM (
  SELECT /*+ MERGE(l, r) BROADCAST(d) */ 100 DIV (5 - l.c) AS v
  FROM lim_sales l JOIN lim_stock r ON l.k = r.k AND r.qty < l.qty
  JOIN lim_dim d ON l.c = d.c
  LIMIT 1
) t
GROUP BY v
