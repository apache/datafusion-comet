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

-- Test parse_url() - native execution (Compatible)

statement
CREATE TABLE test_parse_url(url string) USING parquet

statement
INSERT INTO test_parse_url VALUES
  ('http://spark.apache.org/path?query=1'),
  ('https://user:pass@host:8080/path?k=v#ref'),
  ('http://example.com/path?a=1&b=2&a=3'),
  ('ftp://ftp.example.com/dir/file.txt'),
  (NULL)

-- HOST
query
SELECT parse_url(url, 'HOST') FROM test_parse_url

-- PATH
query
SELECT parse_url(url, 'PATH') FROM test_parse_url

-- QUERY (no key)
query
SELECT parse_url(url, 'QUERY') FROM test_parse_url

-- QUERY with key
query
SELECT parse_url(url, 'QUERY', 'k') FROM test_parse_url

-- PROTOCOL
query
SELECT parse_url(url, 'PROTOCOL') FROM test_parse_url

-- REF (fragment)
query
SELECT parse_url(url, 'REF') FROM test_parse_url

-- AUTHORITY
query
SELECT parse_url(url, 'AUTHORITY') FROM test_parse_url

-- USERINFO
query
SELECT parse_url(url, 'USERINFO') FROM test_parse_url

-- FILE
query
SELECT parse_url(url, 'FILE') FROM test_parse_url

-- literal arguments
query
SELECT parse_url('http://example.com/path?foo=bar', 'HOST')

query
SELECT parse_url('http://example.com/path?foo=bar', 'PATH')

query
SELECT parse_url('http://example.com/path?foo=bar', 'QUERY')

query
SELECT parse_url('http://example.com/path?foo=bar', 'QUERY', 'foo')

query
SELECT parse_url('http://example.com/path?foo=bar', 'PROTOCOL')

-- NULL handling
query
SELECT parse_url(NULL, 'HOST')

query
SELECT parse_url('http://example.com', NULL)

-- invalid part key
query
SELECT parse_url('http://example.com', 'INVALID')

-- malformed URL returns NULL
query
SELECT parse_url('not a url at all', 'HOST')

query
SELECT parse_url('', 'HOST')

-- column-valued part key
statement
CREATE TABLE test_parse_url_parts(url string, part string, key string) USING parquet

statement
INSERT INTO test_parse_url_parts VALUES
  ('http://example.com/path?foo=bar', 'HOST', NULL),
  ('http://example.com/path?foo=bar', 'PATH', NULL),
  ('http://example.com/path?foo=bar', 'QUERY', 'foo'),
  ('https://user:pw@host:9090/p?a=1#frag', 'REF', NULL),
  ('https://user:pw@host:9090/p?a=1#frag', 'USERINFO', NULL)

query
SELECT parse_url(url, part) FROM test_parse_url_parts

query
SELECT parse_url(url, 'QUERY', key) FROM test_parse_url_parts WHERE key IS NOT NULL

-- previously divergent edge cases (now fixed)
query
SELECT parse_url('http://example.com//double//slashes', 'PATH')

query
SELECT parse_url('http://example.com/path?key=value%20encoded', 'QUERY', 'key')

query
SELECT parse_url('http://example.com/path?', 'QUERY')

query
SELECT parse_url('http://example.com#frag', 'FILE')

query
SELECT parse_url('http://[::1]:8080/path', 'HOST')

query
SELECT parse_url('http://example.com/path?a=1&a=2', 'QUERY', 'a')

-- Fix #2: FILE without explicit path
query
SELECT parse_url('http://example.com?foo=bar', 'FILE')

-- Fix #3: PATH on trailing slash
query
SELECT parse_url('http://example.com/', 'PATH')

-- query value containing '='
query
SELECT parse_url('http://host/p?a=b=c', 'QUERY', 'a')

-- 3-arg with non-QUERY part returns NULL
query
SELECT parse_url('http://host/path', 'HOST', 'key')

-- empty port
query
SELECT parse_url('http://host:/path', 'HOST')

-- regex metachar in query key (Spark treats key as regex pattern)
query
SELECT parse_url('http://h/p?abc=1', 'QUERY', '.bc')

-- non-digit port returns NULL for HOST
query
SELECT parse_url('http://host:abc/', 'HOST')

-- non-digit port: other parts still work
query
SELECT parse_url('http://host:abc/', 'AUTHORITY')

-- unbalanced IPv6 bracket is invalid
query
SELECT parse_url('http://[::1/path', 'AUTHORITY')

-- relative references (no scheme) are parsed like java.net.URI
statement
CREATE TABLE test_parse_url_relative(url string) USING parquet

statement
INSERT INTO test_parse_url_relative VALUES
  ('/'),
  ('notaurl'),
  ('a/b:c?id=1'),
  ('?id=7'),
  ('#frag'),
  ('/p#a?id=1'),
  ('/shop/item/123?ref=abc&id=42#top'),
  ('/r?to=http://x.com/a&id=1'),
  ('//example.com'),
  ('//user:pw@example.com:8080/p?id=1#f'),
  ('///p?id=3'),
  ('//#f'),
  ('//?id=4'),
  (':'),
  (':foo'),
  ('//'),
  ('http://'),
  ('http://example.com/r?to=https://y.com&id=9'),
  (''),
  (NULL)

query
SELECT url, parse_url(url, 'HOST'), parse_url(url, 'PATH'), parse_url(url, 'QUERY'),
  parse_url(url, 'REF'), parse_url(url, 'PROTOCOL'), parse_url(url, 'FILE'),
  parse_url(url, 'AUTHORITY'), parse_url(url, 'USERINFO'), parse_url(url, 'QUERY', 'id')
FROM test_parse_url_relative

-- characters java.net.URI rejects, and nearby ones it accepts
statement
CREATE TABLE test_parse_url_chars(url string) USING parquet

statement
INSERT INTO test_parse_url_chars VALUES
  ('/p|q'),
  ('?a=b|c'),
  ('/p"q'),
  ('/p\\q'),
  ('/p^q'),
  ('/p`q'),
  ('/p%zz'),
  ('/p%4'),
  ('/p%41?id=%2F'),
  ('/p[1]'),
  ('?a=[1]#[b]'),
  ('#a#b'),
  ('/p?q#f?'),
  ('/péq?id=é'),
  ('http://example.com/p|q'),
  ('http://example.com/p?id=%zz'),
  ('http://example.com/p[1]'),
  ('http://example.com/p?id=[1]'),
  ('http://example.com/p#a#b'),
  ('http://[::1]:8080/p'),
  (NULL)

query
SELECT url, parse_url(url, 'HOST'), parse_url(url, 'PATH'), parse_url(url, 'QUERY'),
  parse_url(url, 'REF'), parse_url(url, 'PROTOCOL'), parse_url(url, 'FILE'),
  parse_url(url, 'AUTHORITY'), parse_url(url, 'USERINFO'), parse_url(url, 'QUERY', 'id')
FROM test_parse_url_chars

-- scheme names and opaque URIs (scheme-specific part not starting with '/')
statement
CREATE TABLE test_parse_url_schemes(url string) USING parquet

statement
INSERT INTO test_parse_url_schemes VALUES
  ('mailto:x'),
  ('mailto:a[b]'),
  ('mailto:x#f'),
  ('mailto:x#f#g'),
  ('urn:isbn:123'),
  ('http:p?id=1'),
  ('http:?id=1'),
  ('http:'),
  ('http:#f'),
  ('user_id:5'),
  ('5:30'),
  ('1http://example.com/p'),
  ('h.t-t+p://example.com/p?id=1'),
  ('HTTP://example.com/p'),
  ('http:/p?id=1'),
  (NULL)

query
SELECT url, parse_url(url, 'HOST'), parse_url(url, 'PATH'), parse_url(url, 'QUERY'),
  parse_url(url, 'REF'), parse_url(url, 'PROTOCOL'), parse_url(url, 'FILE'),
  parse_url(url, 'AUTHORITY'), parse_url(url, 'USERINFO'), parse_url(url, 'QUERY', 'id')
FROM test_parse_url_schemes

-- registry-based authorities (no HOST or USERINFO), server-based ones, and ones java.net.URI rejects
statement
CREATE TABLE test_parse_url_authority(url string) USING parquet

statement
INSERT INTO test_parse_url_authority VALUES
  ('http://a_b.com/p'),
  ('http://a_b.com/p?id=1#f'),
  ('http://u@v@h/p'),
  ('http://u@a_b.com:80/p'),
  ('http://-a.com/p'),
  ('http://a-.com/p'),
  ('http://a-/p'),
  ('http://a..b/p'),
  ('http://.a/p'),
  ('http://a.b./p'),
  ('http://a.1/p'),
  ('http://a.1b/p'),
  ('http://1a/p'),
  ('http://123/p'),
  ('http://é.com/p'),
  ('http://%41.com/p'),
  ('http://a~b/p'),
  ('http://a,b/p'),
  ('http://u@/p'),
  ('http://@/p'),
  ('http://@h/p'),
  ('http://u%41:p@h/p'),
  ('http://é@h/p'),
  ('http://:80/p'),
  ('http://u@:80/p'),
  ('http://h:80:90/p'),
  ('http://h:-1/p'),
  ('http://h:2147483647/p'),
  ('http://h:2147483648/p'),
  ('http://h:000000000000080/p'),
  ('http://1.2.3.4:80/p'),
  ('http://1.2.3/p'),
  ('http://1.2.3.4.5/p'),
  ('http://1.2.3.256/p'),
  ('http://001.2.3.0004/p'),
  ('http://1.2.3.4a/p'),
  ('http://[1:2:3:4:5:6:7:8]:80/p'),
  ('http://u@[::1]:/p'),
  ('http://[::ffff:1.2.3.4]/p'),
  ('http://[1:2:3:4:5:6:1.2.3.4]/p'),
  ('http://[1::]/p'),
  ('http://[::]/p'),
  ('http://[fe80::1%eth0]:80/p'),
  ('http://[fe80::1%25en_0.1]/p'),
  ('http://[]/p'),
  ('http://[g]/p'),
  ('http://[1.2.3.4]/p'),
  ('http://[1:2:3]/p'),
  ('http://[12345::]/p'),
  ('http://[1:2:3:4:5:6:7::8]/p'),
  ('http://[1::2::3]/p'),
  ('http://[:::1]/p'),
  ('http://[::1.2.3]/p'),
  ('http://[::1]x/p'),
  ('http://[::1]:x/p'),
  ('http://[::1]:2147483648/p'),
  ('http://[::1]]/p'),
  ('http://a[::1]/p'),
  ('http://u@v@[::1]/p'),
  ('http://u[x]@h/p'),
  ('http://]/p'),
  ('http://[fe80::1%]/p'),
  ('http://[fe80::1%a-b]/p'),
  ('http://[fe80::1%é]/p'),
  ('http://[fe80::1%a%b]/p'),
  ('http://[%eth0]/p'),
  ('http://u%zz@[fe80::1%eth0]/p'),
  ('http://[fe80::1%eth0]/%zz'),
  ('http://[fe80::1%eth0]/?a=%zz'),
  ('http://h/[fe80::1%eth0]'),
  ('http://h?[fe80::1%eth0]'),
  ('http://h%eth0/p'),
  (NULL)

query
SELECT url, parse_url(url, 'HOST'), parse_url(url, 'PATH'), parse_url(url, 'QUERY'),
  parse_url(url, 'REF'), parse_url(url, 'PROTOCOL'), parse_url(url, 'FILE'),
  parse_url(url, 'AUTHORITY'), parse_url(url, 'USERINFO'), parse_url(url, 'QUERY', 'id')
FROM test_parse_url_authority
