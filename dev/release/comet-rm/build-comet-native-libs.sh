#!/bin/bash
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
#

# builds a comet binary

set -e

REPO=$1
COMMIT=$2
ARCH=$3

function usage {
  local NAME=$(basename $0)
  echo "Usage: ${NAME} [git repo] [commit] [arm64 | amd64]"
  exit 1
}

if [ $# -ne 3 ]
then
  usage
fi

if [ "$ARCH" != "arm64" ] && [ "$ARCH" != "amd64" ]
then
  usage
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null && pwd)"

echo "Building architecture: ${ARCH} for ${REPO} at commit ${COMMIT}"
rm -fr comet
git clone "$REPO" comet
cd comet
git checkout "$COMMIT"

# jemalloc takes the page size of the machine it is built on, and fails every allocation on a
# kernel whose pages are larger. Fix it at 4 KiB so that the published library does not depend on the
# machine that built it. Kernels with 64 KiB pages, which some arm64 distributions use, need a
# library built from source with JEMALLOC_SYS_WITH_LG_PAGE=16. The user guide says so.
export JEMALLOC_SYS_WITH_LG_PAGE=12

make core-${ARCH}-libs
