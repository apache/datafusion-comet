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

The optional Lance driver uses the input partitions planned by Lance Spark 0.9.0.
Follow the [driver build instructions](https://github.com/apache/datafusion-comet/blob/main/contrib/lance/README.md)
and add the driver JAR alongside Comet and the Lance Spark connector. If the loaded
`libcomet` lacks the `lance-reader` capability, Spark keeps the connector's scan
even when the setting below is enabled.

## Configuration

<!-- The docs build runs without the Lance module. LanceScanSuite checks this table. -->
<!-- prettier-ignore-start -->
| Config | Description | Default Value |
|--------|-------------|---------------|
| `spark.comet.scan.lanceNative.enabled` | Use the native Lance reader for supported scans when the loaded libcomet provides it. | false |
<!-- prettier-ignore-end -->
