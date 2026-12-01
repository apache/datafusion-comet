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

# Expression Compatibility (Spark 4.1)

Compatibility notes for Comet running on Apache Spark 4.1. Expressions that are not 100%
Spark-compatible fall back to Spark by default, except those with a JVM codegen-dispatch
path, which stay in the Comet pipeline (see the
[Compatibility Guide](../../index.md#default-implementations-and-opt-ins) for when results can
differ from Spark). Set
`spark.comet.expression.EXPRNAME.allowIncompatible=true`, where `EXPRNAME` is the Spark
expression class name, to run Comet's native implementation despite its differences
from Spark. See the [Comet Supported Expressions Guide](../../../expressions.md)
for more information on this configuration setting.

```{toctree}
:maxdepth: 1

aggregate
array
datetime
map
math
misc
string
struct
url
cast
```
