#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Downloads the JUnit 4 providers that Surefire and Failsafe resolve only when
# they run tests, so a build with -DskipTests leaves them in the local Maven
# repository. The versions come from the root pom.xml.
#
# maven-dependency-plugin is pinned to 3.1.1, the version the org.apache:apache
# parent POM gives the build, so this adds no plugin download.
#
# Usage, from the repository root: dev/ci/resolve-test-providers.sh

set -euo pipefail

DEPENDENCY_PLUGIN=org.apache.maven.plugins:maven-dependency-plugin:3.1.1

for property in maven-surefire-plugin.version maven-failsafe-plugin.version; do
  version=$(sed -n "s:.*<${property}>\(.*\)</${property}>.*:\1:p" pom.xml)
  if [ -z "$version" ]; then
    echo "::error::Could not read <${property}> from pom.xml."
    exit 1
  fi
  dev/ci/mvn-retry.sh ./mvnw -B -N "${DEPENDENCY_PLUGIN}:get" \
    "-Dartifact=org.apache.maven.surefire:surefire-junit4:${version}"
done
