# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Run with spark-submit, the packaged Comet and Lance Spark jars, and pylance."""

import argparse
import tempfile
from pathlib import Path

import lance
import pyarrow as pa
from pyspark.sql import SparkSession


def check(spark, path, expect_reader):
    type_url = "type.googleapis.com/comet.contrib.lance.LanceScan"
    assert spark._jvm.org.apache.comet.NativeBase.supportsNativeScan(type_url) == expect_reader
    table = pa.table({"id": range(12), "label": ["a", None, "c"] * 4, "u": pa.array(range(2**63, 2**63 + 12), pa.uint64())})
    lance.write_dataset(table, path, max_rows_per_file=4, max_rows_per_group=4)
    lance.write_dataset(pa.table({"id": [99], "label": ["later"], "u": pa.array([99], pa.uint64())}), path, mode="append")

    def read(native):
        spark.conf.set("spark.comet.scan.lanceNative.enabled", str(native).lower())
        df = spark.read.format("lance").option("version", "1").load(str(path))
        df = df.where("id >= 2").select("label", "id", "u")
        rows = df.collect()
        plan = df._jdf.queryExecution().executedPlan()
        reasons = spark._jvm.org.apache.comet.ExtendedExplainInfo().getFallbackReasons(plan)
        return rows, plan.toString(), [reasons.apply(i) for i in range(reasons.size())]

    reference, jvm_plan, disabled_reasons = read(False)
    actual, native_plan, reasons = read(True)
    assert any("spark.comet.scan.lanceNative.enabled" in r for r in disabled_reasons), disabled_reasons
    assert "CometLanceNativeScan" not in jvm_plan, jvm_plan
    assert ("CometLanceNativeScan" in native_plan) == expect_reader, native_plan
    if not expect_reader:
        assert "BatchScan" in native_plan, native_plan
        assert any(type_url in r for r in reasons), reasons
    assert sorted(actual, key=lambda r: r.id) == sorted(reference, key=lambda r: r.id)
    assert sorted(r.id for r in actual) == list(range(2, 12))
    meta = spark.read.format("lance").load(str(path)).select("_fragid")
    assert "CometLanceNativeScan" not in meta._jdf.queryExecution().executedPlan().toString()
    assert len(meta.collect()) == 13


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--stock-driver", action="store_true")
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            check(spark, Path(tmp) / "events.lance", not args.stock_driver)
        print("Stock fallback passed" if args.stock_driver else "Lance native scan parity passed")
    finally:
        spark.stop()
