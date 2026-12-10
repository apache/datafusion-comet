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

Build the driver on JDK 17 with `./mvnw -Pspark-4.1,lance package -DskipTests`.
The driver jar uses the Comet plugin and the Lance Spark 0.9.0 connector on the
Spark classpath. Set `spark.comet.scan.lanceNative.enabled=true` to offer
eligible scans to a native library that advertises the `lance-reader` capability.
With stock Comet, Lance Spark reads the original input partitions.
