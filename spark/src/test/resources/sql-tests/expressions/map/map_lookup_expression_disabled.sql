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

-- Config: spark.comet.expression.GetMapValue.enabled=false

statement
CREATE TABLE lookup_expression_disabled(m MAP<DOUBLE, INT>, k DOUBLE) USING parquet

statement
INSERT INTO lookup_expression_disabled VALUES (map(double('0.0'), 7), double('-0.0'))

query expect_fallback(Expression support is disabled. Set spark.comet.expression.GetMapValue.enabled=true to enable it.)
SELECT m[k] FROM lookup_expression_disabled

query expect_dispatch(element_at)
SELECT element_at(m, k) FROM lookup_expression_disabled

statement
SET spark.comet.expression.GetMapValue.enabled=true

statement
SET spark.comet.expression.ElementAt.enabled=false

query expect_fallback(Expression support is disabled. Set spark.comet.expression.ElementAt.enabled=true to enable it.)
SELECT element_at(m, k) FROM lookup_expression_disabled

query expect_dispatch(getmapvalue)
SELECT m[k] FROM lookup_expression_disabled
