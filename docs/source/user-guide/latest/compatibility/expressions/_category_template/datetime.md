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

# Date/Time Expressions

- **TruncTimestamp (date_trunc)**: In non-UTC sessions, `date_trunc` uses codegen dispatch by
  default, producing Spark-identical results. For supported inputs, set `spark.comet.expression.TruncTimestamp.allowIncompatible=true`
  to opt in to the Rust implementation; see "Date and Time Functions" and "Timezone Database
  Versions" below for where its results can differ.

## Date and Time Functions

Comet's native implementation of date and time functions may produce different results than Spark for dates
far in the future (approximately beyond year 2100). This is because Comet uses the chrono-tz library for
timezone calculations, which has limited support for Daylight Saving Time (DST) rules beyond the IANA
time zone database's explicit transitions. For a region time zone that observes DST, such as
`America/Los_Angeles` or its short ID `PST`, summer times after 2099 are off by the DST offset. This
affects `hour`, casts from timestamps to strings and dates, and `from_utc_timestamp`, which run in
Rust by default. Fixed offsets and the `SystemV` zones are not affected. See
[#6816](https://github.com/apache/datafusion-comet/issues/6816).

`from_utc_timestamp` also converts within Chrono's calendar range, years -262143 to 262142. For a
timestamp outside it, which `timestamp_micros` can produce, Comet raises an error where Spark returns a
value. This happens with fixed offsets too. The error can be
`The local time does not exist because there is a gap in the local time.`, which is misleading: the
cause is the range limit, not a daylight saving time gap. Spark's documented timestamp range of years
0001 to 9999 is well inside it.

If you need to process dates far in the future with accurate timezone handling, consider:

- Using timezone-naive types (`timestamp_ntz`) when timezone conversion is not required
- Falling back to Spark for these specific operations

### Timezone Database Versions

Comet's Rust code converts between instants and local time with the IANA timezone database that
chrono-tz compiles into the Comet library. Spark uses the JVM's timezone database (`tzdb.dat`), whose
version depends on the JDK build and on whether its timezone data has been updated. When the two versions
have different rules for a timezone, local times that Comet computes in Rust for that timezone can differ
from Spark's for the affected dates. That covers `hour`, casts between timestamps and strings or dates,
`date_trunc`, `from_utc_timestamp`, and parsing strings as timestamps. Comet logs a warning at startup
when the two versions differ.

<!--BEGIN:EXPR_COMPAT[datetime]-->

<!--END:EXPR_COMPAT-->
