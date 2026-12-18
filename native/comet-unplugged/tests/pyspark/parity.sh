#!/usr/bin/env bash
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

# Runs PySpark's Spark Connect parity suites against a comet-connect server on localhost:15002.
#
#   parity.sh <spark-source-dir> <python> <output-dir>
#
# <spark-source-dir> is a Spark 4.1 checkout. <python> has pyspark-client's dependencies plus
# pytest, pytest-timeout and py4j. Start comet-connect in <spark-source-dir>, because some tests read
# files by paths relative to it. Then summarize with: <python> summarize.py <output-dir>
set -u
SPARK=$1
PYTHON=$2
OUT=$3
mkdir -p "$OUT"
cd "$SPARK/python"
SUITES="dataframe functions column group sql types creation collection conf errors readwriter
datasources stat serde repartition subquery tvf catalog dataframe_query_context observation udf"
for s in $SUITES; do
  # SPARK_SKIP_CONNECT_COMPAT_TESTS runs the suites as pyspark-client does, without a JVM.
  SPARK_CONNECT_TESTING_REMOTE=sc://localhost:15002 SPARK_SKIP_CONNECT_COMPAT_TESTS=1 \
    "$PYTHON" -m pytest -q -p no:cacheprovider --timeout=30 \
    --junitxml="$OUT/$s.xml" "pyspark/sql/tests/connect/test_parity_$s.py" > "$OUT/$s.log" 2>&1
  echo "$s: $(tail -1 "$OUT/$s.log")"
done
