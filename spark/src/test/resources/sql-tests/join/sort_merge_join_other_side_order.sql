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

-- A sort above a sort-merge join whose other side is sorted on more than the join key.
--
-- DataFusion before 57 reports an inner, left or right sort-merge join as ordered by the streamed
-- side's order followed by the other side's (apache/datafusion#25052). Streamed rows that tie on
-- their order each repeat the other side's rows, so the second part does not hold. The sort that
-- the window below needs then passed its input through unsorted, and `dense_rank` gave tied rows
-- different ranks. Each subquery sorts its side by (id, y) for `row_number`, and keys 1 and 2 have
-- two streamed rows each.

-- Plan sort-merge joins.
-- Config: spark.sql.autoBroadcastJoinThreshold=-1
-- Config: spark.sql.adaptive.autoBroadcastJoinThreshold=-1

statement
CREATE TABLE smj_order_left(k INT, v INT) USING parquet

statement
INSERT INTO smj_order_left VALUES (1, 10), (1, 20), (2, 30), (2, 40), (3, 50)

statement
CREATE TABLE smj_order_right(id INT, y INT) USING parquet

statement
INSERT INTO smj_order_right VALUES (1, 100), (1, 200), (2, 300), (2, 400), (4, 500)

-- Inner join: the join keys are equal, so a sort by (k, y) is enough to show it.
query
SELECT k, v, y, rn, dense_rank() OVER (PARTITION BY k ORDER BY y) AS r
FROM smj_order_left
JOIN (
  SELECT id, y, row_number() OVER (PARTITION BY id ORDER BY y) AS rn FROM smj_order_right
) t ON k = id

-- Left outer join: the sort has to name the other side's key too.
query
SELECT k, v, id, y, rn, dense_rank() OVER (PARTITION BY k ORDER BY id, y) AS r
FROM smj_order_left
LEFT JOIN (
  SELECT id, y, row_number() OVER (PARTITION BY id ORDER BY y) AS rn FROM smj_order_right
) t ON k = id

-- Right outer join: the right side is streamed, and the left side's order is the one to hide.
query
SELECT k, v, id, y, rn, dense_rank() OVER (PARTITION BY k ORDER BY id, y) AS r
FROM (
  SELECT id, y, row_number() OVER (PARTITION BY id ORDER BY y) AS rn FROM smj_order_right
) t
RIGHT JOIN smj_order_left ON id = k
