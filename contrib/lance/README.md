<!--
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

# Lance scan driver

This Spark driver plugin translates the input partitions planned by Lance Spark 0.9.0
into a Comet scan plan. A standard Comet build produces a native library
(`libcomet`) without the Lance Rust reader. With that library, Lance Spark reads
the partitions even if `spark.comet.scan.lanceNative.enabled=true`. When the loaded
library advertises `lance-reader`, enabling the setting lets Comet read eligible scans.

Build the standalone driver on JDK 17 with `./mvnw -Pspark-4.1,lance package -DskipTests`.
The resulting `comet-contrib-lance-spark4.1_2.13-1.3.0-SNAPSHOT.jar` contains the
driver classes and service registrations. Spark supplies Comet and Lance Spark on
the classpath. CI builds and tests this module against Comet main. Loading the JAR
alongside standard Comet also lets us verify fallback to the Lance Spark reader.

The [reader bundle build](https://github.com/wirybeaver/datafusion-comet/pull/1)
compiles this driver module against its pinned Comet 1.2.0 release. Maven merges the
classes and service registrations from that 1.2.0 driver JAR into the bundle along
with Comet and the reader-enabled `libcomet`. To run it, supply the bundle JAR and
the Lance Spark connector JAR. Building the bundle requires no separate build of
the main-branch driver JAR.
