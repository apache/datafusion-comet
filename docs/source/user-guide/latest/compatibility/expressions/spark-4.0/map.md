<!---
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Map Expressions

## MapSort (Spark 4.0+)

Spark 4.0 inserts `MapSort` to normalize map values when they appear in shuffle hash partitioning
keys, in `try_element_at`, and in other contexts where map ordering must be deterministic. Comet
implements `MapSort` in Rust for supported scalar map keys.

When `spark.comet.exec.strictFloatingPoint=true`, `MapSort` falls back to Spark for maps whose
keys contain `Float` or `Double`. Arrow's sort uses
IEEE total ordering for floating-point, which differs from Spark's `Double.compare` semantics for
`NaN` and `-0.0`.

<!--BEGIN:EXPR_COMPAT[map]-->

## GetMapValue

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Spark looks a key up in its SQL ordering, so `-0.0` matches a `+0.0` key and all `NaN`s match each other; Comet's native map lookup compares the raw Arrow values.
- Comet's native map lookup compares string keys as `UTF8_BINARY` and cannot honour a non-default collation.
- Comet's native `map_extract` casts the lookup key to the map's exact Arrow key type, which cannot reproduce Spark's equality for a complex key type (for example a `NULL` inside the lookup key aborts the cast against a non-nullable nested component).

## MapFromArrays

The following differences from Spark are always present and do not require any additional configuration:

- Spark rejects a `NULL` element inside the keys array with a `RuntimeException` (`Cannot use null as map key`); Comet's native `map_from_arrays` / `map_from_entries` does not detect a per-element `NULL` key and produces a map with a `NULL` key instead ([#4680](https://github.com/apache/datafusion-comet/issues/4680)).

By default, `MapFromArrays` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.MapFromArrays.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Spark finds duplicate map keys that hold a `FLOAT` or `DOUBLE` by value, so NaNs with different bits are one key, and so are `-0.0` and `0.0` inside a struct or array key. From Spark 4.0, a `-0.0` key is also normalized to `0.0`, unless `spark.sql.legacy.disableMapKeyNormalization` is set. Comet's native map construction compares the keys' bits ([#6549](https://github.com/apache/datafusion-comet/issues/6549)).
- `spark.sql.mapKeyDedupPolicy` is set to `LAST_WIN`; Comet's native map construction does not implement LAST_WIN dedup semantics.

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Comet has no native path for a nondeterministic operand such as `rand()` or `monotonically_increasing_id()`, because the native `NULL` guard would evaluate it twice.

## MapFromEntries

The following differences from Spark are always present and do not require any additional configuration:

- Spark rejects a `NULL` element inside the keys array with a `RuntimeException` (`Cannot use null as map key`); Comet's native `map_from_arrays` / `map_from_entries` does not detect a per-element `NULL` key and produces a map with a `NULL` key instead ([#4680](https://github.com/apache/datafusion-comet/issues/4680)).

By default, `MapFromEntries` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.MapFromEntries.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- `BinaryType` is not supported as a map key in `map_from_entries`
- `BinaryType` is not supported as a map value in `map_from_entries`
- Spark finds duplicate map keys that hold a `FLOAT` or `DOUBLE` by value, so NaNs with different bits are one key, and so are `-0.0` and `0.0` inside a struct or array key. From Spark 4.0, a `-0.0` key is also normalized to `0.0`, unless `spark.sql.legacy.disableMapKeyNormalization` is set. Comet's native map construction compares the keys' bits ([#6549](https://github.com/apache/datafusion-comet/issues/6549)).
- `spark.sql.mapKeyDedupPolicy` is set to `LAST_WIN`; Comet's native map construction does not implement LAST_WIN dedup semantics.

## MapSort

The following incompatibilities cause `MapSort` to fall back to Spark by default. Set `spark.comet.expression.MapSort.allowIncompatible=true` to enable Comet acceleration despite these differences.

- MapSort on floating-point keys is not 100% compatible with Spark when `spark.comet.exec.strictFloatingPoint=true`.

The following cases are not supported by Comet and always fall back to Spark, regardless of any `allowIncompatible` setting:

- MapSort is unsupported for non-scalar key types (struct, array, map, etc.).

## StringToMap

By default, `StringToMap` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.StringToMap.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- `spark.sql.legacy.truncateForEmptyRegexSplit` is enabled, so trailing empty split entries may differ from Spark.
- `str_to_map` does not support non-UTF8_BINARY collations on the input string or delimiters.

<!--END:EXPR_COMPAT-->
