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

-- Config: spark.comet.exec.scalaUDF.codegen.enabled=true
-- ConfigMatrix: spark.sql.ansi.enabled=false,true

statement
CREATE TABLE test_log1p(v double) USING parquet

-- -0.91845703125, 2.0 and 0.670311110015402 expose last-bit differences across math libraries.
statement
INSERT INTO test_log1p VALUES
  (NULL), (double('NaN')), (double('-Infinity')), (double('Infinity')),
  (-1.0000000000000002D), (-1.0D), (-0.9999999999999999D),
  (-0.91845703125D), (-0.5D), (-1.0E-20D), (-0.0D), (0.0D), (1.0E-20D),
  (0.2D), (0.670311110015402D), (1.0D), (2.0D), (9.0D),
  (1.7976931348623157E308D)

-- Negate after the Parquet read to exercise a NaN with its sign bit set.
query expect_dispatch(log1p)
SELECT v, log1p(v), log1p(-v) FROM test_log1p

-- literal arguments
query
SELECT v, log1p(0.0), log1p(1.0), log1p(9), log1p(2.0D) FROM test_log1p
