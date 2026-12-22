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
The resulting `comet-contrib-lance-spark4.1_2.13-1.4.0-SNAPSHOT.jar` contains the
driver classes and service registrations. Spark supplies Comet and Lance Spark on
the classpath. CI builds and tests this module against Comet main. Loading the JAR
alongside standard Comet also lets us verify fallback to the Lance Spark reader.

## Reader bundle for Comet 1.3.0-rc1

Run `contrib/lance/build-bundle.sh` with JDK 17, Rust and protoc. The bundle
build verifies the `1.3.0-rc1` tag against its pinned commit, then builds its own
`libcomet` with the Lance reader and bundle lockfile. Its Maven assembly combines
the driver and Comet plugin into one jar. Use this jar as the Comet plugin alongside
Lance Spark 0.9.0 on both driver and executors. The output is
`contrib/lance/target/comet-lance-4.1_2.13-0.1.0-SNAPSHOT.jar`.
It contains the native library for the build platform. Both debug and release
builds write to this path.

Comet 1.3.0-rc1 predates the [scan registry](https://github.com/apache/datafusion-comet/pull/8039).
The build applies the registry's pinned Rust changes to a temporary checkout of
RC1. [The version pins](versions.env) identify the release, the registry's base
and its revision. The script fetches missing commits from Apache's repository.
The [driver patch](patches/release-reader.patch) sets the Maven parent to
`1.3.0`, the version declared by RC1. The Scala sources compile unchanged.

The reader crate links Comet as an `rlib` and produces the JNI library that the
bundle packages as `libcomet`. Its `JNI_OnLoad` registers the Lance type URL,
the `lance-reader` capability and the scan planner together. On the driver,
Comet checks that capability before replacing a scan. On each executor, the
registry routes the scan payload to the Lance planner by its exact type URL.
Load the same bundle on all nodes. If an executor loads a library without the
provider after the driver has selected the scan, the task fails.

CI compiles the driver against main and tests fallback when the reader is absent.
After updating the driver, rebuild the bundle and run the Spark job below to
check the driver and Rust reader together.

The Arrow relocation backport lets Lance JNI and Comet share the Arrow Java
allocator namespace. It can be dropped when the
pinned release includes [#7901](https://github.com/apache/datafusion-comet/pull/7901).

## Local Spark parity check

The smoke test uses Spark 4.1, Scala 2.13, Lance Spark 0.9.0, and Python packages
`pyspark`, `pylance` and `pyarrow`. Set `COMET_JAR` to the generated Lance-enabled Comet jar and
`LANCE_JAR` to the Lance Spark connector jar. The JVM reference and native scan run
against the same dataset. The test checks the physical scan node as well as its results.

The opt-in Comet jar and Lance must use one Arrow Java allocator namespace for the C
Data Interface. Put the opt-in Comet jar ahead of the Lance bundle for Arrow, and
Spark's Jackson jars ahead of the Lance bundle for Spark's Scala Jackson module.
Supply the same classpath on the driver and executors.

```sh
spark_jackson=$(find "$SPARK_HOME/jars" -name '*jackson*.jar' | paste -sd: -)
scan_cp="$spark_jackson:$COMET_JAR:$LANCE_JAR"
spark-submit --master 'local[2]' --jars "$COMET_JAR,$LANCE_JAR" \
  --driver-class-path "$scan_cp" \
  --conf "spark.executor.extraClassPath=$scan_cp" \
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
  --conf spark.plugins=org.apache.spark.CometPlugin \
  --conf spark.memory.offHeap.enabled=true --conf spark.memory.offHeap.size=1g \
  --conf spark.comet.nativeLoadRequired=true --conf spark.sql.adaptive.enabled=false \
  contrib/lance/tests/spark_scan.py
```

To verify fallback, use the Comet JAR and standalone driver JAR built from main
alongside the connector JAR. Put Spark's Jackson JARs first and the Lance
connector ahead of Comet on the Java classpath. Run the same smoke test
with `--stock-driver` to check that an enabled scan uses the connector and
reports the missing reader capability.
