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

-- Config: spark.comet.exec.scalaUDF.codegen.enabled=false

statement
CREATE TABLE lookup_dispatch_disabled(
  md MAP<DOUBLE, INT>, kd DOUBLE,
  ma MAP<ARRAY<INT>, INT>, ka ARRAY<INT>) USING parquet

statement
INSERT INTO lookup_dispatch_disabled VALUES
  (map(double('0.0'), 7), double('-0.0'), map(array(1), 7), array(1))

query expect_fallback(getmapvalue: spark.comet.exec.scalaUDF.codegen.enabled=false)
SELECT md[kd] FROM lookup_dispatch_disabled

query expect_fallback(element_at: spark.comet.exec.scalaUDF.codegen.enabled=false)
SELECT element_at(md, kd) FROM lookup_dispatch_disabled

query expect_fallback(getmapvalue: spark.comet.exec.scalaUDF.codegen.enabled=false)
SELECT ma[ka] FROM lookup_dispatch_disabled

query expect_fallback(element_at: spark.comet.exec.scalaUDF.codegen.enabled=false)
SELECT element_at(ma, ka) FROM lookup_dispatch_disabled
