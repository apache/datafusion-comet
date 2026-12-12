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

# Lance scans

The optional Lance driver accepts partitions planned by the Lance Spark 0.9.0 connector.
Set `spark.comet.scan.lanceNative.enabled` to `true` to use a Rust reader for supported
scans. The setting defaults to `false`. When the loaded Comet native library does not
provide the Lance reader, the scan falls back to Spark and uses the connector's reader.

<!--BEGIN:CONFIG_TABLE[lance]-->
<!--END:CONFIG_TABLE-->
