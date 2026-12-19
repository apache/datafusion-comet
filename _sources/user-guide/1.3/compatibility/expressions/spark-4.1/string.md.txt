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

# String Expressions

<!--BEGIN:EXPR_COMPAT[string]-->

## BitLength

The following cases are not supported by Comet and always fall back to Spark, regardless of any `allowIncompatible` setting:

- `BinaryType` input is not supported

## Concat

By default, `Concat` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.Concat.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- concat does not support non-UTF8_BINARY collations (https://github.com/apache/datafusion-comet/issues/2190)

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- CONCAT supports only string input parameters

## ConcatWs

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- all arguments are foldable

## Contains

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Non-UTF8_BINARY collated operands are routed through the JVM codegen dispatcher (Spark's own `doGenCode`) because native comparison is byte-wise.

## EndsWith

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Non-UTF8_BINARY collated operands are routed through the JVM codegen dispatcher (Spark's own `doGenCode`) because native comparison is byte-wise.

## GetJsonObject

By default, `GetJsonObject` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.GetJsonObject.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Spark allows single-quoted JSON and unescaped control characters which Comet does not support
- Very long numbers near Jackson's 1000-digit limit can depend on Spark's recycled parser buffer, which Comet cannot reproduce from the input alone
- Selected JSON integers outside the 64-bit range and very long numbers can lose precision or fail during Comet's native JSON materialization
- Some selected floating-point values can differ from Spark at decimal parsing or Java-version formatting boundaries
- When a returned object or array contains duplicate keys, Spark preserves them while Comet's native JSON materialization keeps only the last value

## InitCap

By default, `InitCap` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.InitCap.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Treats hyphen as a word separator (e.g. `robert rose-smith` produces `Robert Rose-Smith` instead of Spark's `Robert Rose-smith`) (https://github.com/apache/datafusion-comet/issues/1052)

## Levenshtein

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Non-default (non-UTF8_BINARY) collated input. The native kernel compares raw bytes, so collation-aware comparison has no native path.

## Like

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- LIKE with a custom escape character (only `\` is supported natively)
- Non-UTF8_BINARY collated operands are routed through the JVM codegen dispatcher (Spark's own `doGenCode`) because native comparison is byte-wise.

## Lower

By default, `Lower` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.caseConversion.enabled=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Results can vary depending on locale and character set

## OctetLength

The following cases are not supported by Comet and always fall back to Spark, regardless of any `allowIncompatible` setting:

- `BinaryType` input is not supported

## RLike

The following cases use Comet's native implementation by default:

- A `UTF8_BINARY` literal pattern admitted by the [plan-time compatibility analyzer](../../regex.md#when-the-rust-engine-is-safe) is evaluated natively by default.

For applicable cases where Comet does not select its native implementation automatically, `RLike` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.RLike.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- For applicable literal patterns outside the automatically admitted subset, the native Rust regex engine may behave differently from Java regex.

## RandStr

The following cases are not supported by Comet and always fall back to Spark, regardless of any `allowIncompatible` setting:

- `length` must be a literal value
- `length` must be non-negative
- `seed` must be a literal value

## RegExpReplace

By default, `RegExpReplace` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.RegExpReplace.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Regexp pattern may not be compatible with Spark

## Reverse

By default, `Reverse` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.Reverse.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- native reverse does not support arrays whose element type contains binary, struct, or map
- reverse does not support non-UTF8_BINARY collations (https://github.com/apache/datafusion-comet/issues/2190)

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- reverse has no native implementation for binary input

## StartsWith

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Non-UTF8_BINARY collated operands are routed through the JVM codegen dispatcher (Spark's own `doGenCode`) because native comparison is byte-wise.

## StringInstr

For applicable cases where Comet does not select its native implementation automatically, `StringInstr` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.StringInstr.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- Spark evaluates non-UTF8_BINARY collated string input under its collation, while Comet's native instr compares raw bytes

## StringLPad

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Literal values are not supported for the `str` argument.
- Only scalar values are supported for the `pad` argument.

## StringRPad

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- Literal values are not supported for the `str` argument.
- Only scalar values are supported for the `pad` argument.

## StringRepeat

The following differences from Spark are always present and do not require any additional configuration:

- A negative argument for the number of times to repeat throws an exception instead of returning an empty string as Spark does

## StringReplace

The following cases use Comet's native implementation by default:

- Native by default for a direct string column with a non-empty, valid UTF-8 search literal and either a replacement literal (both at most 64 KiB) or a replacement column (search at most 256 bytes and at most 8 MiB when broadcast per batch), under UTF8_BINARY collation. Other cases use the JVM codegen dispatcher by default.

For applicable cases where Comet does not select its native implementation automatically, `StringReplace` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.StringReplace.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- Unrestricted native arguments can change malformed UTF-8 results or Spark's NULL short-circuit behavior, ignore non-default collations, or overflow Arrow offsets when scalars are broadcast

## StringSplit

By default, `StringSplit` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.StringSplit.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Regex engine differences between Java and Rust

## StringTranslate

By default, `StringTranslate` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.expression.StringTranslate.allowIncompatible=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- DataFusion's translate iterates over Unicode graphemes (Spark uses code points) and substitutes U+0000 instead of treating it as a deletion sentinel

## StringTrim

For applicable cases where Comet does not select its native implementation automatically, `StringTrim` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.StringTrim.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- Spark evaluates non-UTF8_BINARY collated string input under its collation, while Comet's native trim with a trim string compares raw bytes

## StringTrimLeft

For applicable cases where Comet does not select its native implementation automatically, `StringTrimLeft` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.StringTrimLeft.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- Spark evaluates non-UTF8_BINARY collated string input under its collation, while Comet's native ltrim with a trim string compares raw bytes

## StringTrimRight

For applicable cases where Comet does not select its native implementation automatically, `StringTrimRight` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.StringTrimRight.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- Spark evaluates non-UTF8_BINARY collated string input under its collation, while Comet's native rtrim with a trim string compares raw bytes

## SubstringIndex

For applicable cases where Comet does not select its native implementation automatically, `SubstringIndex` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline) by default. Set `spark.comet.expression.SubstringIndex.allowIncompatible=true` to explicitly select Comet's native implementation, which has the following differences from Spark:

- Spark evaluates non-UTF8_BINARY collated string input under its collation, while Comet's native substring_index compares raw bytes

## UnBase64

The following cases have no native implementation and always run in the JVM using Spark's code-generated implementation (inside the Comet pipeline):

- unbase64 with failOnError = true uses stricter RFC 4648 validation that is not yet implemented natively
- unbase64 with a non-trivial child expression uses the JVM codegen dispatcher to preserve Spark's short-circuit evaluation (native path is limited to column and literal children)

## Upper

By default, `Upper` is evaluated in the JVM using Spark's own code-generated implementation (run inside the Comet pipeline), which matches Spark exactly. Set `spark.comet.caseConversion.enabled=true` to opt into Comet's native implementation instead, which has the following differences from Spark:

- Results can vary depending on locale and character set

<!--END:EXPR_COMPAT-->
