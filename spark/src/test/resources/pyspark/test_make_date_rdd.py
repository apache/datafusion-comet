#!/usr/bin/env python3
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

"""Partial consumption through PySpark's DataFrame.rdd bridge."""

import os

import pytest
from pyspark.sql import SparkSession

from conftest import resolve_comet_jar


@pytest.fixture(scope="module")
def spark():
    jar = resolve_comet_jar()
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--jars {jar} --driver-class-path {jar} pyspark-shell"
    )
    session = (
        SparkSession.builder.master("local[2]")
        .appName("comet-make-date-rdd")
        .config("spark.plugins", "org.apache.spark.CometPlugin")
        .config("spark.comet.batchSize", "8192")
        .config(
            "spark.shuffle.manager",
            "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager",
        )
        .config("spark.memory.offHeap.enabled", "true")
        .config("spark.memory.offHeap.size", "2g")
        .getOrCreate()
    )
    try:
        yield session
    finally:
        session.stop()


@pytest.mark.parametrize(
    "ansi,year,month,error",
    [
        ("true", 2024, 13, "MonthOfYear"),
        ("true", 6000000, 1, "ARITHMETIC_OVERFLOW"),
        ("false", 6000000, 1, "ARITHMETIC_OVERFLOW"),
    ],
)
def test_make_date_rdd_partial_consumption(spark, tmp_path, ansi, year, month, error):
    path = str(tmp_path / "dates")
    spark.conf.set("spark.comet.enabled", "false")
    spark.range(4096, numPartitions=1).selectExpr(
        "id",
        f"if(id = 4095, {year}, 2024) AS y",
        f"if(id = 4095, {month}, 1) AS m",
    ).write.parquet(path)

    spark.conf.set("spark.comet.enabled", "true")
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    for aqe in ("false", "true"):
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        # Wide rows make Python serialization emit a batch before the invalid last row.
        source = spark.read.parquet(path)
        if aqe == "true":
            source = source.repartition(1)
        df = source.selectExpr(
            "unix_date(make_date(y, m, 1)) AS d",
            "repeat(sha2(cast(id AS STRING), 512), 512) AS padding",
        )
        for frame in (df, df.limit(4096)):
            plan = frame._jdf.queryExecution().executedPlan()
            assert frame.rdd.take(1)[0].d == 19723
            executed = plan.toString()
            assert "CometProject" in executed, executed
            if aqe == "true":
                assert "AdaptiveSparkPlan" in executed, executed
        with pytest.raises(Exception, match=error):
            df.rdd.count()


def test_make_date_rdd_preserves_arrow_map_input(spark, tmp_path):
    session = spark.newSession()
    session.conf.set("spark.comet.enabled", "true")
    session.conf.set("spark.comet.exec.pyarrowUDF.enabled", "true")
    session.conf.set("spark.sql.ansi.enabled", "true")
    session.conf.set("spark.sql.adaptive.enabled", "false")
    session.conf.set("spark.sql.codegen.wholeStage", "false")
    session.conf.set("spark.sql.execution.arrow.useLargeVarTypes", "false")

    path = str(tmp_path / "months")
    session.range(1, 4, numPartitions=1).selectExpr("cast(id AS int) AS m").write.parquet(
        path
    )
    dates = session.read.parquet(path).selectExpr(
        "m", "unix_date(make_date(2024, m, 1)) AS d"
    )
    result = dates.mapInArrow(lambda batches: batches, dates.schema).selectExpr(
        "d", "unix_date(make_date(2025, m, 1)) AS next_year"
    )
    plan = result._jdf.queryExecution().executedPlan().toString()
    assert "CometMapInBatch" in plan, plan
    assert "CometRowIterator" in plan, plan
    expected = result.collect()
    assert result.rdd.collect() == expected
