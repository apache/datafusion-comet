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

# Runs a Maven invocation with bounded retries on Maven Central download
# failures (HTTP 403, 404, 429, transfer errors, missing plugin prefix, or a
# missing scala-compiler jar). Non-download failures such as compile errors or
# lint violations still fail on the first attempt.
#
# Maven caches a 404 in the local repository and will not re-query Central on
# its own, so retries pass -U right after the Maven command. Backoff matches
# .github/actions/maven-bootstrap: 10s, 20s, 40s plus 0-4s of jitter.
#
# The captured log lives in a mktemp file outside the checkout and is removed
# on exit so downstream clean-tree checks stay clean.
#
# Usage: dev/ci/mvn-retry.sh <mvnw> [args...]

set -euo pipefail

mvn_cmd="${1:?usage: mvn-retry.sh <mvnw> [args...]}"
shift

log=$(mktemp)
trap 'rm -f "$log"' EXIT

retry_pattern='^\[(ERROR|FATAL)\] .*(No plugin found for prefix|could not be resolved|Could not transfer|Could not find artifact|ClassNotFoundException: scala\.tools\.nsc\.Main)'
update=()

for attempt in 1 2 3 4; do
  if "$mvn_cmd" ${update[@]+"${update[@]}"} "$@" 2>&1 | tee "$log"; then
    exit 0
  fi
  if ! grep -qE "$retry_pattern" "$log"; then
    echo "::error::Maven failed for a reason other than a download, such as a compile error or lint violation; not retrying."
    exit 1
  fi
  if [ "$attempt" -eq 4 ]; then
    echo "::error::Maven could not download a plugin or dependency after $attempt attempts."
    exit 1
  fi
  delay=$((10 * (1 << (attempt - 1)) + RANDOM % 5))
  echo "::warning::Maven failed to download a plugin or dependency (attempt $attempt of 4); retrying in ${delay}s with -U."
  sleep "$delay"
  update=(-U)
done
