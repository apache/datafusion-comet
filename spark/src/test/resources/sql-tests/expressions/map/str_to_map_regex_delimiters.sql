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

-- Spark splits on the delimiters of str_to_map as Java regular expressions, while Comet's native
-- str_to_map searches for them as plain text. Delimiters for which the two can differ go through
-- the JVM codegen dispatcher.

statement
CREATE TABLE test_str_to_map_regex(s STRING, pair_delim STRING, key_value_delim STRING) USING parquet

statement
INSERT INTO test_str_to_map_regex VALUES
  ('a:1|b:2', '\\|', ':'),
  ('a:1  b=2', ' +', '[:=]'),
  ('a:1,b:2', ',', ':'),
  (NULL, '\\|', ':')

-- escaped metacharacter
query expect_dispatch(str_to_map)
SELECT str_to_map(s, '\\|', ':') FROM test_str_to_map_regex

-- quantifier in the pair delimiter, character class in the key-value delimiter
query expect_dispatch(str_to_map)
SELECT str_to_map(s, ' +', '[:=]') FROM test_str_to_map_regex

-- delimiters from columns
query expect_dispatch(str_to_map)
SELECT str_to_map(s, pair_delim, key_value_delim) FROM test_str_to_map_regex

-- an empty delimiter splits between all characters
query expect_dispatch(str_to_map)
SELECT str_to_map(s, ',', '') FROM test_str_to_map_regex

-- an unescaped metacharacter also splits between all characters, which repeats the empty key
query expect_error_class(DUPLICATED_MAP_KEY)
SELECT str_to_map(s, '|', ':') FROM test_str_to_map_regex

-- plain text delimiters still run natively
query expect_native(str_to_map)
SELECT str_to_map(s, ',', ':') FROM test_str_to_map_regex

query expect_native(str_to_map)
SELECT str_to_map(s, ', ', ']}') FROM test_str_to_map_regex
