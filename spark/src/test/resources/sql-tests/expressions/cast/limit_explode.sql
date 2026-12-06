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
-- Config: spark.sql.codegen.wholeStage=true
-- Config: spark.comet.exec.scalaUDF.codegen.enabled=true
-- ConfigMatrix: spark.sql.adaptive.enabled=false,true
-- ConfigMatrix: spark.comet.batchSize=2,8192
-- LIMIT with OFFSET plans a limit of `limit + offset`, which Spark needs folded.
-- ConstantFolding: enabled

statement
CREATE TABLE explode_limit(g STRING, a ARRAY<STRING>, m MAP<STRING, STRING>) USING parquet

statement
INSERT INTO explode_limit SELECT /*+ COALESCE(1) */ * FROM VALUES
  ('same', array('1', '2', 'bad'), map('a', '1', 'b', 'bad')),
  ('next', array('1', '2'), NULL),
  ('next', array('bad'), NULL),
  ('outer', CAST(array() AS ARRAY<STRING>), NULL),
  ('outer', CAST(NULL AS ARRAY<STRING>), NULL),
  ('outer', array('1', 'bad'), NULL),
  ('off', array('9'), NULL),
  ('off', array('2', 'bad'), NULL),
  ('idx', array('1', '0'), NULL)

statement
INSERT INTO explode_limit
SELECT 'long', concat(array_repeat('1', 8192), array('bad')), NULL

-- With whole-stage codegen, Spark projects every element of an array before the root LIMIT
-- checks its count, so the third element raises.
query expect_error_class(CAST_INVALID_INPUT)
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'same' LIMIT 1

-- The bad element is in a later native batch of the same array, even at batchSize=8192.
query expect_error_class(CAST_INVALID_INPUT)
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'long' LIMIT 1

query expect_error_class(CAST_INVALID_INPUT)
SELECT pos, CAST(x AS INT) FROM explode_limit
LATERAL VIEW posexplode(a) e AS pos, x WHERE g = 'same' LIMIT 1

query expect_error_class(CAST_INVALID_INPUT)
SELECT CAST(v AS INT) FROM explode_limit
LATERAL VIEW explode(m) e AS k, v WHERE g = 'same' LIMIT 1

-- An empty and a NULL array each give one row, so the third row opens the bad array.
query expect_error_class(CAST_INVALID_INPUT)
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode_outer(a) e AS x WHERE g = 'outer' LIMIT 3

-- Two NULLs. The third array isn't reached.
query
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode_outer(a) e AS x WHERE g = 'outer' LIMIT 2

-- The bad element is in the next array, which Spark doesn't reach.
query
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'next' LIMIT 2

-- The limit needs two rows, the second from the array that holds the bad element.
query expect_error_class(CAST_INVALID_INPUT)
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'off' LIMIT 1 OFFSET 1

-- Spark finishes the array the same way when explode reads from a shuffle.
query expect_error_class(CAST_INVALID_INPUT)
SELECT CAST(x AS INT)
FROM (SELECT a FROM explode_limit WHERE g = 'same' DISTRIBUTE BY g)
LATERAL VIEW explode(a) e AS x LIMIT 1

-- A make_date projection stays a Spark projection until the limit is planned.
query expect_error_class(CAST_INVALID_INPUT)
SELECT make_date(2020, 2, CAST(x AS INT)) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'same' LIMIT 1

-- With ANSI off, an index of zero still raises, so Spark finishes that array too.
statement
SET spark.sql.ansi.enabled=false

query expect_error_class(INVALID_INDEX_OF_ZERO)
SELECT element_at(array(10, 20), CAST(x AS INT)) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'idx' LIMIT 1

statement
SET spark.sql.ansi.enabled=true

-- Without whole-stage codegen, Spark projects only the rows the LIMIT takes.
statement
SET spark.sql.codegen.wholeStage=false

query
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'same' LIMIT 1

query
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'long' LIMIT 1

query
SELECT CAST(x AS INT) FROM explode_limit
LATERAL VIEW explode(a) e AS x WHERE g = 'off' LIMIT 1 OFFSET 1
