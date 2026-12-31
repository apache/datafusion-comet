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

set -euo pipefail

profile=release
case "${1:-}" in
  --debug) profile=debug; shift ;;
esac
if [[ $# != 0 ]]; then echo "Usage: $0 [--debug]" >&2; exit 2; fi

bundle=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$bundle" rev-parse --show-toplevel)
source "$bundle/versions.env"
out="$bundle/target"
mkdir -p "$out"
# Keep both the native binary and its build cache separate from stock Comet.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$out/cargo}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR=$(cd "$CARGO_TARGET_DIR" && pwd)
stage=$(mktemp -d "$out/build.XXXXXX")
trap 'rm -rf "$stage"' EXIT

git clone -q --shared --no-checkout -- "$repo" "$stage/comet"
cd "$stage/comet"
upstream=https://github.com/apache/datafusion-comet.git
tag="refs/tags/$COMET_RELEASE"
if ! git show-ref --verify --quiet "$tag"; then
  git fetch --no-tags "$upstream" "$tag:$tag"
fi
if [[ $(git rev-parse "$tag^{commit}") != "$COMET_REV" ]]; then
  echo "Comet tag $COMET_RELEASE does not resolve to pinned commit $COMET_REV" >&2
  exit 1
fi
git checkout -q --detach "$COMET_REV"

# Backport the linked providers and their Spark driver check together.
# One line of context accommodates the release's extra scan handler.
if ! git cat-file -e "$REGISTRY_BASE" || ! git cat-file -e "$REGISTRY_REV"; then
  git fetch --no-tags --depth=1 "$upstream" "$REGISTRY_BASE" "$REGISTRY_REV"
fi
git diff --unified=1 "$REGISTRY_BASE" "$REGISTRY_REV" -- \
  native/core/src native/core/Cargo.toml \
  spark/src/main/java/org/apache/comet/NativeBase.java \
  spark/src/main/scala/org/apache/comet/rules/CometScanContrib.scala | git apply

cp "$bundle/pom.xml" contrib/lance/
mkdir -p contrib/lance/{spark,bundle,reader}
cp "$bundle/bundle/pom.xml" contrib/lance/bundle/
cp -R "$bundle/spark/pom.xml" "$bundle/spark/src" contrib/lance/spark/
cp -R "$bundle/reader/Cargo.toml" "$bundle/reader/src" "$bundle/Cargo.lock" contrib/lance/reader/
for patch in "$bundle"/patches/*.patch; do
  git apply "$patch"
done

args=(build --locked)
if [[ $profile == release ]]; then args+=(--release); fi
(cd contrib/lance/reader && cargo "${args[@]}")

# Package the library containing the linked Lance provider.
case "$(uname -s)" in
  Darwin) suffix=dylib ;;
  Linux) suffix=so ;;
  *) echo "Unsupported native bundle platform: $(uname -s)" >&2; exit 1 ;;
esac
lib="libcomet.$suffix"
reader="$CARGO_TARGET_DIR/$profile/libcomet_lance.$suffix"
jni="$stage/jni"
mkdir "$jni"
cp "$reader" "$jni/$lib"
./mvnw -B -f contrib/lance/pom.xml package -Pspark-4.1 -Drevision="$BUNDLE_VERSION" \
  '-Dcomet.arrow.relocation.exclude=org/apache/arrow/**' -Djni.dir="$jni" -Dmaven.test.skip=true
jar="contrib/lance/bundle/target/comet-lance-4.1_2.13-$BUNDLE_VERSION.jar"
entry=$(unzip -Z1 "$jar" | awk -v lib="$lib" '$0 ~ "^org/apache/comet/[^/]+/[^/]+/" lib "$" {print}')
unzip -p "$jar" "$entry" | cmp - "$reader"
artifact="$out/${jar##*/}"
mv "$jar" "$artifact"
echo "Built $artifact"
