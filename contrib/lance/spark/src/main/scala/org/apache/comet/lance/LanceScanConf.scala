/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet.lance

import org.apache.comet.{CometConfigProvider, ConfigBuilder, ConfigEntry}

object LanceScanConf {
  val enabled: ConfigEntry[Boolean] =
    ConfigBuilder("spark.comet.scan.lanceNative.enabled")
      .category("lance")
      .doc(
        "Use the native Lance reader for supported scans when the loaded libcomet provides it.")
      .booleanConf
      .createWithDefault(false)
}

class LanceConfigProvider extends CometConfigProvider {
  override def configs: Seq[ConfigEntry[_]] = Seq(LanceScanConf.enabled)
  override def docPage: String = "lance.md"
  override def docCategory: String = LanceScanConf.enabled.category
}
