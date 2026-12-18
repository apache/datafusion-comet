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
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- MinSparkVersion: 4.2
-- ConstantFolding: enabled
-- Config: spark.sql.optimizer.mapLookupHashThreshold=1
-- Config: spark.sql.codegen.factoryMode=CODEGEN_ONLY
-- Config: spark.sql.codegen.wholeStage=true

statement
CREATE TABLE test_map_lookup_folded_hash(k DOUBLE) USING parquet

statement
INSERT INTO test_map_lookup_folded_hash VALUES (double('0.0')), (double('-0.0'))

-- map_from_arrays folds to a map literal and avoids the rewrite of map(...)[k] into CASE.
query expect_dispatch(element_at)
SELECT element_at(map_from_arrays(array(0D), array(7)), k) FROM test_map_lookup_folded_hash

query expect_dispatch(getmapvalue)
SELECT map_from_arrays(array(0D), array(7))[k] FROM test_map_lookup_folded_hash
