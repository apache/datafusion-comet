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

"""Runs PySpark against a comet-connect server: python smoke.py [sc://host:port]"""

import sys
import tempfile
from pyspark.sql import SparkSession, functions as F

url = sys.argv[1] if len(sys.argv) > 1 else "sc://localhost:15002"
spark = SparkSession.builder.remote(url).getOrCreate()
results = []

def expect_error(name, fn, cls):
    try:
        fn()
        results.append((name, "FAIL"))
        print(f"--- {name}: FAIL, no error")
    except Exception as e:
        ok = type(e).__name__ == cls
        results.append((name, "ok" if ok else "FAIL"))
        print(f"--- {name}: {'ok' if ok else 'FAIL'} {type(e).__name__}: {str(e)[:300]}")

def check(name, fn):
    try:
        out = fn()
        results.append((name, "ok"))
        print(f"--- {name}: ok")
        if out is not None:
            print(out)
    except Exception as e:
        results.append((name, "FAIL"))
        print(f"--- {name}: FAIL {type(e).__name__}: {str(e)[:400]}")

check("version", lambda: spark.version)
check("sql collect", lambda: spark.sql("SELECT 1 AS a, 'x' AS b, CAST(2.5 AS DOUBLE) AS c").collect())
check("sql show", lambda: spark.sql("SELECT concat('a', NULL) AS n, 7 / 2 AS d, abs(-3) AS ab").show())
check("range", lambda: spark.range(5).collect())
check("range filter select", lambda: spark.range(10).filter(F.col("id") % 2 == 0).select((F.col("id") * 10).alias("x"), F.col("id") / 4).show())
check("printSchema", lambda: spark.sql("SELECT 1 AS a, array(1,2) AS arr, named_struct('x', 1, 'y', 'z') AS s").printSchema())
check("toPandas", lambda: spark.range(3).withColumn("s", F.lit("hi")).toPandas())
check("createDataFrame", lambda: spark.createDataFrame([(1, "a"), (2, "b"), (3, None)], ["k", "v"]).collect())
def write_parquet():
    import pyarrow as pa
    import pyarrow.parquet as pq

    d = tempfile.mkdtemp()
    pq.write_table(pa.table({"id": [1, 2, 3, 4, 5], "cat": ["a", "b", "a", "b", "c"], "amt": [10.0, 20.5, 30.0, None, 5.5]}), f"{d}/sales.parquet")
    pq.write_table(pa.table({"cat": ["a", "b", "d"], "label": ["Alpha", "Beta", "Delta"]}), f"{d}/cats.parquet")
    return d
d = write_parquet()
sales = spark.read.parquet(f"{d}/sales.parquet")
cats = spark.read.parquet(f"{d}/cats.parquet")
check("read parquet", lambda: sales.show())
check("groupBy agg", lambda: sales.groupBy("cat").agg(F.sum("amt"), F.count("*"), F.avg("amt").alias("avg_amt")).orderBy("cat").show())
check("join on cond", lambda: sales.join(cats, sales.cat == cats.cat, "left").orderBy(sales.id).show())
check("join using", lambda: sales.join(cats, "cat").orderBy("id").show())
check("when/otherwise", lambda: sales.select("id", F.when(F.col("amt") > 15, "big").otherwise("small").alias("size")).show())
check("temp view + sql", lambda: (sales.createOrReplaceTempView("sales"), spark.sql("SELECT cat, max(amt) m FROM sales GROUP BY cat ORDER BY cat").show())[1])
check("sql ddl", lambda: spark.sql(f"CREATE EXTERNAL TABLE cats STORED AS PARQUET LOCATION '{d}/cats.parquet'").collect())
check("table()", lambda: spark.table("cats").show())
check("union/distinct", lambda: sales.select("cat").union(cats.select("cat")).distinct().orderBy("cat").show())
check("dropDuplicates/drop/rename", lambda: sales.dropDuplicates(["cat"]).drop("amt").withColumnRenamed("cat", "category").orderBy("id").show())
check("selectExpr/filter str", lambda: sales.selectExpr("id", "amt * 2 AS dbl").filter("dbl > 30").show())
check("intersect", lambda: sales.select("cat").intersect(cats.select("cat")).orderBy("cat").show())
check("subtract", lambda: sales.select("cat").subtract(cats.select("cat")).show())
check("rollup", lambda: sales.rollup("cat").agg(F.sum("amt").alias("total")).orderBy("cat").show())
check("cube", lambda: sales.cube("cat").count().orderBy("cat").show())
def write_text():
    with open(f"{d}/people.csv", "w") as f:
        f.write("name,age\nann,31\nbob,42\n")
    with open(f"{d}/people.json", "w") as f:
        f.write('{"name": "ann", "age": 31}\n{"name": "bob", "age": 42}\n')
write_text()
check("read csv", lambda: spark.read.csv(f"{d}/people.csv", header=True).filter(F.col("age") > 35).show())
check("read json", lambda: spark.read.json(f"{d}/people.json").orderBy(F.col("age").desc()).show())
check("count", lambda: sales.count())
check("explain", lambda: sales.filter(F.col("id") > 2).explain())
check("conf", lambda: (spark.conf.set("spark.sql.ansi.enabled", "false"), spark.conf.get("spark.sql.ansi.enabled"))[1])
expect_error("analysis error", lambda: sales.select("nope").collect(), "AnalysisException")
expect_error("parse error", lambda: spark.sql("SELEC 1").collect(), "ParseException")
check("show vertical/truncate", lambda: spark.sql("SELECT 'a very long string value here' AS s, 1 AS n").show(truncate=10, vertical=True))
print()
failed = [n for n, r in results if r != "ok"]
print(f"{len(results) - len(failed)}/{len(results)} passed, failed: {failed}")
sys.exit(1 if failed else 0)
