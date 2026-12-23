#!/bin/bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

###
# This file is based on the script release-build.sh in Spark
###

function usage {
  local NAME=$(basename $0)
  cat << EOF
usage: $NAME options

Publish signed artifacts to Maven.

Options
  -u ASF_USERNAME - Username of ASF committer account
  -r LOCAL_REPO - path to temporary local maven repo (created and written to by 'build-release-comet.sh')

The following will be prompted for -
  ASF_PASSWORD - Password of ASF committer account
  GPG_KEY - GPG key used to sign release artifacts
  GPG_PASSPHRASE - Passphrase for GPG key
EOF
  exit 1
}

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null && pwd)"
COMET_HOME_DIR=$SCRIPT_DIR/../..

ASF_USERNAME=""
ASF_PASSWORD=""
LOCAL_REPO=""
STAGED_REPO_ID=""

NEXUS_ROOT=https://repository.apache.org/service/local/staging
NEXUS_PROFILE=789e15c00fd47

while getopts "u:r:h" opt; do
  case $opt in
    u) ASF_USERNAME="$OPTARG" ;;
    r) LOCAL_REPO="$OPTARG" ;;
    h) usage ;;
    \?) error "Invalid option. Run with -h for help." ;;
  esac
done

if [ "$LOCAL_REPO" == "" ]
then
  echo "Please provide the local Maven repository (from 'build-release-comet.sh')"
  usage
fi

if [ "$ASF_USERNAME" == "" ]
then
  read -p "ASF Username : " ASF_USERNAME && echo ""
fi
# Read some secret information
read -s -p "ASF Password : " ASF_PASSWORD && echo ""
read -s -p "GPG Key (Optional): " GPG_KEY && echo ""
read -s -p "GPG Passphrase : " GPG_PASSPHRASE && echo ""

if [ "$ASF_USERNAME" == "" ] || [ "$ASF_PASSWORD" == "" ] || [ "$GPG_PASSPHRASE" = "" ]
then
  echo "Missing credentials"
  exit 1
fi

# Default GPG command to use
GPG="gpg --pinentry-mode loopback"
if [ "$GPG_KEY" != "" ]
then
  GPG="$GPG -u $GPG_KEY"
fi

# sha1sum on linux, shasum on macos
SHA1SUM=$( which sha1sum || which shasum)

GIT_HASH=$(git rev-parse --short HEAD)

# curl without -f exits 0 on an HTTP error, so a rejected request would look like a success.
function nexus_get {
  curl -fsS -u "$ASF_USERNAME:$ASF_PASSWORD" "$1"
}

function nexus_post {
  curl -fsS -X POST -d "$2" -u "$ASF_USERNAME:$ASF_PASSWORD" -H "Content-Type:application/xml" "$1"
}

function remind_to_drop {
  local status=$?
  if [ $status -ne 0 ] && [ -n "$STAGED_REPO_ID" ]
  then
    echo "Staging repository $STAGED_REPO_ID was not closed. Drop it at" \
      "https://repository.apache.org/#stagingRepositories before running this script again."
  fi
}
trap remind_to_drop EXIT

echo "Preparing artifacts in $LOCAL_REPO"

pushd $LOCAL_REPO/org/apache/datafusion

# Only comet-spark is published. comet-common is shaded into the comet-spark jar and the comet-spark
# pom is flattened, so nothing published refers to comet-common or the parent pom. The build installs
# both locally, and comet-spark-integration only checks the jar.
find . -mindepth 1 -maxdepth 1 ! -name 'comet-spark-spark*' -exec rm -rf {} +

# Keep only the jars and poms. This also removes the signatures and hashes of an earlier run, which
# would otherwise be signed, hashed and uploaded again.
find . -type f ! -name '*.jar' ! -name '*.pom' -delete

if [ -z "$(find . -type f -name '*.pom')" ]
then
  echo "No comet-spark artifacts found in $LOCAL_REPO"
  exit 1
fi

for pom in $(find . -type f -name '*.pom' | sort)
do
  if [ ! -s "${pom%.pom}.jar" ]
  then
    echo "Missing or empty jar for $pom"
    exit 1
  fi
done

echo "Creating hash and signature files"
for file in $(find . -type f | sort)
do
if [ ! -s "$file" ]
then
  echo "Refusing to sign empty file $file"
  exit 1
fi
if ! echo "$GPG_PASSPHRASE" | $GPG --passphrase-fd 0 --output "$file.asc" --detach-sig --armour "$file"
then
  echo "Failed to sign $file"
  exit 1
fi
if [ $(command -v md5) ]; then
  # Available on macOS; -q to keep only hash
  md5 -q "$file" > "$file.md5"
else
  # Available on Linux; cut to keep only hash
  md5sum "$file" | cut -f1 -d' ' > "$file.md5"
fi
$SHA1SUM "$file" | cut -f1 -d' ' > "$file.sha1"
done

EMPTY_FILES=$(find . -type f -empty)
if [ -n "$EMPTY_FILES" ]
then
  echo "Empty files after signing and hashing:"
  echo "$EMPTY_FILES"
  exit 1
fi

# REF: https://support.sonatype.com/hc/en-us/articles/213465818-How-can-I-programmatically-upload-an-artifact-into-Nexus-Repo-2
# REF: https://support.sonatype.com/hc/en-us/articles/213465868-Uploading-to-a-Nexus-Repository-2-Staging-Repository-via-REST-API
echo "Creating Nexus staging repository"

REPO_REQUEST="<promoteRequest><data><description>Apache Datafusion Comet ${COMET_VERSION:-} (commit $GIT_HASH)</description></data></promoteRequest>"
if ! REPO_REQUEST_RESPONSE=$(nexus_post "$NEXUS_ROOT/profiles/$NEXUS_PROFILE/start" "$REPO_REQUEST")
then
  echo "Error creating staged repository. Check the ASF username and password."
  exit 1
fi

STAGED_REPO_ID=$(echo "$REPO_REQUEST_RESPONSE" | xmllint --xpath "//stagedRepositoryId/text()" - 2>/dev/null || true)
if [ "$STAGED_REPO_ID" == "" ]
then
  echo "Error creating staged repository"
  echo "$REPO_REQUEST_RESPONSE"
  exit 1
fi
echo "Created Nexus staging repository: $STAGED_REPO_ID"

NEXUS_UPLOAD=$NEXUS_ROOT/deployByRepositoryId/$STAGED_REPO_ID
echo "Uploading files to $NEXUS_UPLOAD"
for file in $(find . -type f | sort)
do
  # strip leading ./
  FILE_SHORT=$(echo $file | sed -e "s/\.\///")
  DEST_URL="$NEXUS_UPLOAD/org/apache/datafusion/$FILE_SHORT"
  echo "  Uploading $FILE_SHORT"
  if ! curl -fsS -u "$ASF_USERNAME:$ASF_PASSWORD" --upload-file "$FILE_SHORT" "$DEST_URL"
  then
    echo "    - Failed"
    exit 2
  fi
done

echo "Closing nexus staging repository"
REPO_REQUEST="<promoteRequest><data><stagedRepositoryId>$STAGED_REPO_ID</stagedRepositoryId><description>Apache Datafusion Comet ${COMET_VERSION:-} (commit $GIT_HASH)</description></data></promoteRequest>"
if ! nexus_post "$NEXUS_ROOT/profiles/$NEXUS_PROFILE/finish" "$REPO_REQUEST" > /dev/null
then
  echo "Error requesting the close of $STAGED_REPO_ID"
  exit 3
fi

# Nexus closes the repository after the finish request returns, and its rules (signatures, checksums,
# pom contents) can still reject it then, leaving it open.
REPO_TYPE=""
for _ in $(seq 1 60)
do
  sleep 10
  REPO_STATUS=$(nexus_get "$NEXUS_ROOT/repository/$STAGED_REPO_ID")
  REPO_TYPE=$(echo "$REPO_STATUS" | xmllint --xpath "string(//type)" - 2>/dev/null || true)
  [ "$REPO_TYPE" == "closed" ] && break
  ACTIVITY=$(nexus_get "$NEXUS_ROOT/repository/$STAGED_REPO_ID/activity")
  if echo "$ACTIVITY" | grep -qE '<name>(ruleFailed|repositoryCloseFailed)</name>'
  then
    echo "Nexus rejected the close of $STAGED_REPO_ID:"
    echo "$ACTIVITY" | xmllint --xpath \
      "//stagingProperty[name='failureMessage']/value/text()" - 2>/dev/null \
      || echo "  See the Activity tab of $STAGED_REPO_ID in the Nexus UI."
    exit 3
  fi
done

if [ "$REPO_TYPE" != "closed" ]
then
  echo "$STAGED_REPO_ID is still not closed after 10 minutes. Check its Activity tab in the Nexus UI."
  exit 3
fi

trap - EXIT
echo "Closed Nexus staging repository: $STAGED_REPO_ID"

popd