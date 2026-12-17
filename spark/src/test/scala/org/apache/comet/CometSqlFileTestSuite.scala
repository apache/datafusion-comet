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

package org.apache.comet

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import scala.util.{Failure, Success, Try}

import org.scalatest.exceptions.TestFailedException

import org.apache.spark.sql.{CometTestBase, Row}
import org.apache.spark.sql.catalyst.expressions.{Abs, CreateArray, Literal}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.ArrayType

class CometSqlFileTestSuite extends CometTestBase with AdaptiveSparkPlanHelper {

  /** Check if the current Spark version meets a minimum version requirement. */
  private def meetsMinSparkVersion(minVersion: String): Boolean = {
    val current = org.apache.spark.SPARK_VERSION.split("[.-]").take(2).map(_.toInt)
    val required = minVersion.split("[.-]").take(2).map(_.toInt)
    (current(0) > required(0)) ||
    (current(0) == required(0) && current(1) >= required(1))
  }

  /**
   * Check if the current Spark version is at or below a maximum version. Used by paired fixtures
   * where each version range has its own expected error class or output format.
   */
  private def meetsMaxSparkVersion(maxVersion: String): Boolean = {
    val current = org.apache.spark.SPARK_VERSION.split("[.-]").take(2).map(_.toInt)
    val ceiling = maxVersion.split("[.-]").take(2).map(_.toInt)
    (current(0) < ceiling(0)) ||
    (current(0) == ceiling(0) && current(1) <= ceiling(1))
  }

  /**
   * Build a human-readable reason string describing why a fixture is skipped on the current Spark
   * version. Returns None when both constraints are satisfied.
   */
  private def skipReason(parsed: SqlTestFile): Option[String] = {
    val minViolation = parsed.minSparkVersion.filter(!meetsMinSparkVersion(_))
    val maxViolation = parsed.maxSparkVersion.filter(!meetsMaxSparkVersion(_))
    (minViolation, maxViolation) match {
      case (Some(m), _) => Some(s"requires Spark >= $m")
      case (_, Some(m)) => Some(s"requires Spark <= $m")
      case _ => None
    }
  }

  /**
   * When set, each SQL file is run on Spark alone and written to this directory as a sqllogictest
   * file with Spark's answers, instead of being checked against Comet. See [[SqlFileSlt]].
   */
  private val sltOutputDir: Option[File] =
    sys.env.get("COMET_SQL_FILE_TEST_SLT_DIR").filter(_.nonEmpty).map(new File(_))

  private val testResourceDir = {
    val url = getClass.getClassLoader.getResource("sql-tests")
    assert(url != null, "Could not find sql-tests resource directory")
    new File(url.toURI)
  }

  private def discoverTestFiles(dir: File): Seq[File] = {
    if (!dir.exists()) return Seq.empty
    val files = dir.listFiles().toSeq
    val sqlFiles = files.filter(f => f.isFile && f.getName.endsWith(".sql"))
    val subDirFiles = files.filter(_.isDirectory).flatMap(discoverTestFiles)
    sqlFiles ++ subDirFiles
  }

  /** Generate all config combinations from a ConfigMatrix specification. */
  private def configMatrix(matrix: Seq[(String, Seq[String])]): Seq[Seq[(String, String)]] = {
    if (matrix.isEmpty) return Seq(Seq.empty)
    val (key, values) = matrix.head
    val rest = configMatrix(matrix.tail)
    for {
      value <- values
      combo <- rest
    } yield (key, value) +: combo
  }

  // Disable constant folding so that literal expressions are evaluated by Comet's
  // native engine rather than being folded away by Spark's optimizer at plan time.
  private val constantFoldingRule = "org.apache.spark.sql.catalyst.optimizer.ConstantFolding"

  // Most SQL fixtures here predate Spark 4 ANSI default and expect non-ANSI semantics
  // (silent overflow/null on bad input). Individual files can opt in via their own
  // --CONFIG line, which appears later in the pair list and wins.
  private val ansiDisabled = Seq(SQLConf.ANSI_ENABLED.key -> "false")

  /** Apply file settings and restore every SQLConf change, including mid-file SET and RESET. */
  private def withFixtureConfigs(file: SqlTestFile)(body: => Unit): Unit = {
    val conf = spark.sessionState.conf
    val original = conf.getAllConfs
    val optimizerKey = SQLConf.OPTIMIZER_EXCLUDED_RULES.key
    // Matrix settings are appended to configs, so the last value for a key wins as before.
    val configuredRules = file.configs.reverse
      .collectFirst { case (`optimizerKey`, value) =>
        value
      }
      .toSeq
      .flatMap(_.split(","))
    val rules = (configuredRules ++ file.excludedRules ++
      (if (file.constantFoldingEnabled) Seq.empty else Seq(constantFoldingRule)))
      .map(_.trim)
      .filter(_.nonEmpty)
      .distinct
    require(
      !file.constantFoldingEnabled || !rules.contains(constantFoldingRule),
      "ConstantFolding: enabled conflicts with an explicit ConstantFolding exclusion")
    // Spark silently ignores unknown and non-excludable rules. A fixture must fail instead of
    // claiming to test a path that its optimizer settings never reached.
    val optimizer = spark.sessionState.optimizer
    val knownRules = optimizer.defaultBatches.flatMap(_.rules).map(_.ruleName).toSet
    rules.foreach { rule =>
      require(knownRules.contains(rule), s"Unknown optimizer rule: $rule")
      require(
        !optimizer.nonExcludableRules.contains(rule),
        s"Cannot exclude optimizer rule: $rule")
    }
    val configs = ansiDisabled ++ file.configs.filterNot(_._1 == optimizerKey) :+
      (optimizerKey -> rules.mkString(","))
    try {
      withSQLConf(configs: _*)(body)
    } finally {
      val current = conf.getAllConfs
      (current.keySet -- original.keySet).foreach(conf.unsetConf)
      original.foreach { case (key, value) =>
        if (current.get(key) != Some(value)) conf.setConfString(key, value)
      }
    }
  }

  /**
   * Pin the sentinel-query convention for fixtures that route an `expect_error` through the
   * codegen dispatcher. See [[ExpectError]] for the failure mode this guards against.
   */
  private def requireSentinelForCodegenExpectError(
      relativePath: String,
      file: SqlTestFile): Unit = {
    val codegenFlagOn = spark.sessionState.conf.getAllConfs
      .get(CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key)
      .exists(_.equalsIgnoreCase("true"))
    if (!codegenFlagOn) return
    val hasExpectError = file.records.exists {
      case SqlQuery(_, _: ExpectError, _) => true
      case _ => false
    }
    if (!hasExpectError) return
    // The implementation modes check answers and operators. ExpectErrorClass also checks
    // operators, so each can serve as a sentinel without a redundant successful query.
    val hasSentinel = file.records.exists {
      case SqlQuery(
            _,
            CheckCoverageAndAnswer | _: ExpectDispatch | _: ExpectNative | _: ExpectErrorClass,
            _) =>
        true
      case _ => false
    }
    assert(
      hasSentinel,
      s"SQL fixture $relativePath combines `expect_error` with " +
        s"${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=true but is missing a " +
        "sentinel query that checks Comet operators. Without one, a silent fallback to Spark " +
        "would let the `expect_error` queries pass vacuously (Spark raises the same error " +
        "on the fallback path). Add a `query`, `expect_dispatch`, `expect_native` or " +
        "`expect_error_class` so the operator check fails if the query falls back to Spark.")
  }

  private def runTestFile(relativePath: String, file: SqlTestFile): Unit = {
    withFixtureConfigs(file) {
      withTable(file.tables: _*) {
        file.records.foreach {
          case SqlStatement(sql, line) =>
            try {
              val location = if (line > 0) s"$relativePath:$line" else relativePath
              withClue(s"In SQL file $location, executing statement:\n$sql\n") {
                spark.sql(sql)
              }
            } catch {
              case e: Exception =>
                throw new RuntimeException(s"Error executing SQL '$sql' ${e.getMessage}", e)
            }
          case SqlQuery(sql, mode, line) =>
            try {
              val location = if (line > 0) s"$relativePath:$line" else relativePath
              withClue(s"In SQL file $location, executing query:\n$sql\n") {
                mode match {
                  case CheckCoverageAndAnswer =>
                    checkSparkAnswerAndOperator(sql)
                  case SparkAnswerOnly =>
                    checkSparkAnswer(sql)
                  case WithTolerance(tol) =>
                    checkSparkAnswerAndOperatorWithTolerance(sql, tol)
                  case ExpectFallback(reason) =>
                    checkSparkAnswerAndFallbackReason(sql, reason)
                  case ExpectDispatch(names) =>
                    checkSparkAnswerAndImpl(sql, native = Seq.empty, dispatched = names)
                  case ExpectNative(names) =>
                    checkSparkAnswerAndImpl(sql, native = names, dispatched = Seq.empty)
                  case Ignore(reason) =>
                    logInfo(s"IGNORED query ($reason): $sql")
                  case ExpectError(pattern) =>
                    // Check the effective setting after any mid-file SET or RESET.
                    requireSentinelForCodegenExpectError(relativePath, file)
                    val (sparkError, cometError) = checkSparkAnswerMaybeThrows(spark.sql(sql))
                    assert(
                      sparkError.isDefined,
                      s"Expected Spark to throw an error matching '$pattern' but query succeeded")
                    assert(
                      cometError.isDefined,
                      s"Expected Comet to throw an error matching '$pattern' but query succeeded")
                    assert(
                      sparkError.get.getMessage.contains(pattern),
                      s"Spark error '${sparkError.get.getMessage}' does not contain '$pattern'")
                    assert(
                      cometError.get.getMessage.contains(pattern),
                      s"Comet error '${cometError.get.getMessage}' does not contain '$pattern'")
                  case ExpectErrorClass(errorClass) =>
                    checkSparkError(spark.sql(sql), errorClass)
                }
              }

            } catch {
              case e: Exception =>
                throw new RuntimeException(s"Error executing SQL '$sql' ${e.getMessage}", e)
            }
        }
      }
    }
  }

  /**
   * Runs a file on Spark with Comet disabled, returning its settings and sqllogictest records.
   */
  private def recordSlt(
      relativePath: String,
      file: SqlTestFile): (Seq[(String, String)], Seq[String]) = {
    var recorded: (Seq[(String, String)], Seq[String]) = null
    withFixtureConfigs(file) {
      withSQLConf(CometConf.COMET_ENABLED.key -> "false") {
        withTable(file.tables: _*) {
          val conf = spark.sessionState.conf
          val keys = (Seq(SQLConf.ANSI_ENABLED.key, SQLConf.SESSION_LOCAL_TIMEZONE.key) ++
            file.configs.map(_._1).filter { key =>
              key.startsWith("spark.sql.") && key != SQLConf.OPTIMIZER_EXCLUDED_RULES.key
            }).distinct
          val configs = keys.map(key => key -> conf.getConfString(key))
          val records = file.records.flatMap { record =>
            try {
              record match {
                case SqlStatement(sql, _) =>
                  spark.sql(sql)
                  Some(SqlFileSlt.statement(sql))
                case SqlQuery(_, _: Ignore, _) => None
                case SqlQuery(sql, _: ExpectError | _: ExpectErrorClass, line) =>
                  assert(
                    Try(spark.sql(sql).collect()).isFailure,
                    s"$relativePath:$line: expected Spark to fail:\n$sql")
                  Some(SqlFileSlt.error(sql))
                case SqlQuery(sql, _, _) => Some(SqlFileSlt.query(spark.sql(sql), sql))
              }
            } catch {
              case e: Exception =>
                throw new RuntimeException(s"In SQL file $relativePath, recording $record", e)
            }
          }
          recorded = (configs, records)
        }
      }
    }
    recorded
  }

  /**
   * Writes one sqllogictest file per distinct set of Spark answers across the file's
   * `ConfigMatrix`. Most matrices vary settings that don't change the answers, which gives one
   * file. Otherwise the file names carry the settings that differ.
   */
  private def writeSlt(relativePath: String, parsed: SqlTestFile, dir: File): Unit = {
    // Iceberg fixtures need an Iceberg catalog, and Spark's answers include their files' paths.
    val reason = skipReason(parsed).orElse {
      if (relativePath.startsWith("iceberg/")) Some("needs an Iceberg catalog") else None
    }
    reason match {
      case Some(reason) => logInfo(s"SKIPPED ($reason): $relativePath")
      case None =>
        val combinations = configMatrix(parsed.configMatrix)
        val recorded = combinations.map { matrixConfigs =>
          matrixConfigs -> recordSlt(
            relativePath,
            parsed.copy(configs = parsed.configs ++ matrixConfigs))
        }
        val distinct = recorded.filter { case (matrixConfigs, (_, records)) =>
          recorded.find(_._2._2 == records).map(_._1).contains(matrixConfigs)
        }
        val differing = parsed.configMatrix.map(_._1).filter { key =>
          distinct.map(_._1.toMap.get(key)).distinct.size > 1
        }
        distinct.foreach { case (matrixConfigs, (configs, records)) =>
          val suffix = differing
            .map(key => s"${key.split('.').last}=${matrixConfigs.toMap.apply(key)}")
            .map("." + _.replaceAll("[^A-Za-z0-9_=.-]", "_"))
            .mkString
          val target = new File(dir, relativePath.stripSuffix(".sql") + suffix + ".slt")
          target.getParentFile.mkdirs()
          val source = s"spark/src/test/resources/sql-tests/$relativePath"
          Files.write(target.toPath, SqlFileSlt.file(source, configs, records).getBytes(UTF_8))
        }
    }
  }

  // `query tolerance=...` fixtures route through `checkAnswerWithTolerance`, which must treat
  // NaN the way Spark does: two NaNs match, and a NaN against a number does not. See #7672.
  test("tolerance comparison: both sides NaN") {
    Seq(Row(Float.NaN) -> Row(Float.NaN), Row(Double.NaN) -> Row(Double.NaN)).foreach {
      case (actual, expected) =>
        checkAnswerWithTolerance(actual, expected, 1e-6)
    }
  }

  test("tolerance comparison: one-sided NaN") {
    val cases = Seq(
      Row(Float.NaN) -> Row(1.0f),
      Row(1.0f) -> Row(Float.NaN),
      Row(Double.NaN) -> Row(1.0),
      Row(1.0) -> Row(Double.NaN))
    cases.foreach { case (actual, expected) =>
      val error = intercept[TestFailedException] {
        checkAnswerWithTolerance(actual, expected, 1e-6)
      }
      assert(
        error.getMessage.contains("only one side is NaN"),
        s"message should explain the NaN mismatch: ${error.getMessage}")
      assert(
        error.getMessage.contains(s"actual answer ${actual.get(0)}") &&
          error.getMessage.contains(s"correct answer ${expected.get(0)}"),
        s"message should name both operands: ${error.getMessage}")
    }
  }

  test("tolerance comparison: finite values") {
    // A difference of 5e-7 is within absTol; 1e-3 is not.
    checkAnswerWithTolerance(Row(1.0), Row(1.0 + 5e-7), 1e-6)
    checkAnswerWithTolerance(Row(1.0f), Row(1.0f + 5e-7f), 1e-6)
    intercept[TestFailedException] {
      checkAnswerWithTolerance(Row(1.0), Row(1.001), 1e-6)
    }
  }

  // Infinities compare like any other value, so the sign is part of the comparison: +Infinity
  // against -Infinity is a mismatch, as it is in Spark.
  test("tolerance comparison: infinities") {
    checkAnswerWithTolerance(Row(Double.PositiveInfinity), Row(Double.PositiveInfinity), 1e-6)
    checkAnswerWithTolerance(Row(Float.NegativeInfinity), Row(Float.NegativeInfinity), 1e-6)
    intercept[TestFailedException] {
      checkAnswerWithTolerance(Row(Double.PositiveInfinity), Row(1.0), 1e-6)
    }
    intercept[TestFailedException] {
      checkAnswerWithTolerance(Row(Double.PositiveInfinity), Row(Double.NegativeInfinity), 1e-6)
    }
    intercept[TestFailedException] {
      checkAnswerWithTolerance(Row(Float.NegativeInfinity), Row(Float.PositiveInfinity), 1e-6)
    }
  }

  test("SQL fixture optimizer directives control the optimized expression") {
    val default = SqlFileTestParser.parse(Seq.empty)
    withFixtureConfigs(default) {
      val plan = spark.sql("SELECT array(1, 2)").queryExecution.optimizedPlan
      assert(plan.expressions.exists(_.exists(_.isInstanceOf[CreateArray])))
      val nullPlan = spark.sql("SELECT abs(CAST(NULL AS INT))").queryExecution.optimizedPlan
      assert(!nullPlan.expressions.exists(_.exists(_.isInstanceOf[Abs])))
    }
    val folded = SqlFileTestParser.parse(Seq("-- ConstantFolding: enabled"))
    withFixtureConfigs(folded) {
      val plan = spark.sql("SELECT array(1, 2)").queryExecution.optimizedPlan
      assert(plan.expressions.exists(_.exists {
        case Literal(_, _: ArrayType) => true
        case _ => false
      }))
      assert(!plan.expressions.exists(_.exists(_.isInstanceOf[CreateArray])))
    }
    val excluded = SqlFileTestParser.parse(
      Seq("-- ExcludeRules: org.apache.spark.sql.catalyst.optimizer.NullPropagation"))
    withFixtureConfigs(excluded) {
      val plan = spark.sql("SELECT abs(CAST(NULL AS INT))").queryExecution.optimizedPlan
      assert(plan.expressions.exists(_.exists(_.isInstanceOf[Abs])))
      assert(spark.conf.get(SQLConf.OPTIMIZER_EXCLUDED_RULES.key).contains(constantFoldingRule))
    }
  }

  test("SQL fixture optimizer Config and matrix settings retain precedence") {
    val optimizerKey = SQLConf.OPTIMIZER_EXCLUDED_RULES.key
    val nullPropagation = "org.apache.spark.sql.catalyst.optimizer.NullPropagation"
    val eliminateSorts = "org.apache.spark.sql.catalyst.optimizer.EliminateSorts"
    val file = SqlFileTestParser.parse(
      Seq(
        s"-- Config: $optimizerKey=$nullPropagation",
        s"-- ConfigMatrix: $optimizerKey=$eliminateSorts,$nullPropagation",
        s"-- ExcludeRules: $nullPropagation, $nullPropagation"))
    val original = spark.sessionState.conf.getAllConfs
    configMatrix(file.configMatrix).foreach { matrix =>
      withFixtureConfigs(file.copy(configs = file.configs ++ matrix)) {
        val selected = matrix.head._2
        assert(
          spark.conf.get(optimizerKey).split(",").toSeq ==
            Seq(selected, nullPropagation, constantFoldingRule).distinct)
      }
      assert(spark.sessionState.conf.getAllConfs == original)
    }
  }

  test("SQL fixture optimizer directives reject ineffective exclusions") {
    Seq(
      "org.apache.spark.sql.catalyst.optimizer.NoSuchRule" -> "Unknown optimizer rule",
      spark.sessionState.optimizer.nonExcludableRules.head -> "Cannot exclude optimizer rule")
      .foreach { case (rule, message) =>
        val file = SqlFileTestParser.parse(Seq(s"-- ExcludeRules: $rule"))
        assert(
          intercept[IllegalArgumentException](withFixtureConfigs(file) {}).getMessage
            .contains(message))
      }
    val conflict = SqlFileTestParser.parse(
      Seq("-- ConstantFolding: enabled", s"-- ExcludeRules: $constantFoldingRule"))
    assert(
      intercept[IllegalArgumentException](withFixtureConfigs(conflict) {}).getMessage
        .contains("conflicts"))
  }

  test("SQL fixture SET and RESET restore existing and previously unset keys") {
    val key = "spark.comet.sqlFixture.isolation"
    val original = spark.sessionState.conf.getAllConfs
    assert(!original.contains(key))
    val file = SqlFileTestParser.parse(Seq("statement", s"SET $key=first"))
    runTestFile("set-isolation", file)
    assert(spark.sessionState.conf.getAllConfs == original)
    withSQLConf(key -> "original") {
      val before = spark.sessionState.conf.getAllConfs
      runTestFile("set-existing", file)
      assert(spark.sessionState.conf.getAllConfs == before)
      runTestFile("reset-existing", SqlFileTestParser.parse(Seq("statement", s"RESET $key")))
      assert(spark.sessionState.conf.getAllConfs == before)
      runTestFile("reset-all", SqlFileTestParser.parse(Seq("statement", "RESET")))
      assert(spark.sessionState.conf.getAllConfs == before)
    }
  }

  test("SQL fixture settings are restored after a failing statement or query") {
    val key = "spark.comet.sqlFixture.isolation"
    Seq("statement", "query").foreach { directive =>
      val original = spark.sessionState.conf.getAllConfs
      val file = SqlFileTestParser.parse(
        Seq(
          "statement",
          s"SET $key=changed",
          "",
          directive,
          "SELECT * FROM missing_sql_fixture_isolation_table"))
      intercept[RuntimeException](runTestFile("failure-isolation", file))
      assert(spark.sessionState.conf.getAllConfs == original)
    }
  }

  test("SQL fixture SET changes take effect between queries") {
    val file = SqlFileTestParser.parse(
      Seq(
        "statement",
        "CREATE TABLE sql_fixture_set(v STRING) USING parquet",
        "",
        "statement",
        "INSERT INTO sql_fixture_set VALUES ('invalid'), ('1')",
        "",
        "query",
        "SELECT CAST(v AS INT) FROM sql_fixture_set",
        "",
        "statement",
        "SET spark.sql.ansi.enabled=true",
        "",
        "query expect_error(CAST_INVALID_INPUT)",
        "SELECT CAST(v AS INT) FROM sql_fixture_set"))
    val original = spark.sessionState.conf.getAllConfs
    runTestFile("set-between-queries", file)
    assert(spark.sessionState.conf.getAllConfs == original)
  }

  test("SQL fixture SET cannot bypass the dispatcher error sentinel") {
    val file = SqlFileTestParser.parse(
      Seq(
        "-- Config: spark.sql.ansi.enabled=true",
        s"-- Config: ${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=false",
        "statement",
        s"SET ${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=true",
        "",
        "query expect_error(CAST_INVALID_INPUT)",
        "SELECT CAST('invalid' AS INT)"))
    val original = spark.sessionState.conf.getAllConfs
    val error = intercept[Exception](runTestFile("set-dispatcher-sentinel", file))
    assert(error.getMessage.contains("missing a sentinel query"))
    assert(spark.sessionState.conf.getAllConfs == original)
  }

  test("SQL fixture dispatcher sentinel follows SET before an error query") {
    val file = SqlFileTestParser.parse(
      Seq(
        "-- Config: spark.sql.ansi.enabled=true",
        s"-- Config: ${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=true",
        "statement",
        s"SET ${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=false",
        "",
        "query expect_error(CAST_INVALID_INPUT)",
        "SELECT CAST('invalid' AS INT)"))
    val original = spark.sessionState.conf.getAllConfs
    runTestFile("set-disable-dispatcher", file)
    assert(spark.sessionState.conf.getAllConfs == original)
  }

  test("expect_error_class rejects Spark fallback that a message-only check accepts") {
    withParquetTable(Seq(Tuple1(0)), "error_class_runner_input") {
      def fixture(mode: String): SqlTestFile = SqlFileTestParser.parse(
        Seq(
          "-- Config: spark.sql.ansi.enabled=true",
          s"-- Config: ${CometConf.COMET_EXEC_ENABLED.key}=false",
          s"query $mode",
          "SELECT 1 / _1 FROM error_class_runner_input"))

      runTestFile("fallback.sql", fixture("expect_error(DIVIDE_BY_ZERO)"))
      val error = intercept[RuntimeException] {
        runTestFile("fallback.sql", fixture("expect_error_class(DIVIDE_BY_ZERO)"))
      }
      assert(error.getCause.isInstanceOf[TestFailedException])
      assert(error.getCause.getMessage.contains("fallback.sql:4"))
      assert(error.getCause.getMessage.contains("Expected only Comet native operators"))
    }
  }

  test("expect_error_class rejects substring-only error classes") {
    withParquetTable(Seq(Tuple1(0)), "error_class_runner_input") {
      val file = SqlFileTestParser.parse(
        Seq(
          "-- Config: spark.sql.ansi.enabled=true",
          "query expect_error_class(ZERO)",
          "SELECT 1 / _1 FROM error_class_runner_input"))
      val error = intercept[RuntimeException] {
        runTestFile("substring.sql", file)
      }
      assert(error.getCause.isInstanceOf[TestFailedException])
      assert(error.getCause.getMessage.contains("substring.sql:3"))
      assert(error.getCause.getMessage.contains("did not equal"))
      // ScalaTest brackets the differing parts of strings in assertion messages.
      assert(
        error.getCause.getMessage.replace("[", "").replace("]", "").contains("DIVIDE_BY_ZERO"))
    }
  }

  test("expect_error_class checks operators without a successful codegen sentinel") {
    withParquetTable(Seq(Tuple1(0)), "error_class_runner_input") {
      val file = SqlFileTestParser.parse(
        Seq(
          "-- Config: spark.sql.ansi.enabled=true",
          s"-- Config: ${CometConf.COMET_SCALA_UDF_CODEGEN_ENABLED.key}=true",
          "query expect_error(DIVIDE_BY_ZERO)",
          "SELECT 1 / _1 FROM error_class_runner_input",
          "",
          "query expect_error_class(DIVIDE_BY_ZERO)",
          "SELECT 1 / _1 FROM error_class_runner_input"))
      val error = intercept[RuntimeException] {
        runTestFile("sentinel.sql", file.copy(records = file.records.take(1)))
      }
      assert(error.getCause.isInstanceOf[TestFailedException])
      assert(error.getCause.getMessage.contains("sentinel.sql:4"))
      assert(error.getCause.getMessage.contains("is missing a sentinel query"))
      runTestFile("sentinel.sql", file)
    }
  }

  test("expect_error_class rejects successful queries") {
    withParquetTable(Seq(Tuple1(1)), "error_class_runner_input") {
      val file = SqlFileTestParser.parse(
        Seq(
          "-- Config: spark.sql.ansi.enabled=true",
          "query expect_error_class(DIVIDE_BY_ZERO)",
          "SELECT 1 / _1 FROM error_class_runner_input"))
      val error = intercept[RuntimeException] {
        runTestFile("successful.sql", file)
      }
      assert(error.getCause.isInstanceOf[TestFailedException])
      assert(error.getCause.getMessage.contains("successful.sql:3"))
      assert(error.getCause.getMessage.contains("Spark did not fail with DIVIDE_BY_ZERO"))
    }
  }

  // Discover and register all .sql test files
  discoverTestFiles(testResourceDir).foreach { file =>
    val relativePath = testResourceDir.toURI.relativize(file.toURI).getPath
    Try(SqlFileTestParser.parse(file)) match {
      case Failure(error) =>
        // A malformed file must not prevent every other fixture from being registered.
        test(s"sql-file: $relativePath") { throw error }
      case Success(parsed) if sltOutputDir.isDefined =>
        test(s"slt: $relativePath") { writeSlt(relativePath, parsed, sltOutputDir.get) }
      case Success(parsed) =>
        val combinations = configMatrix(parsed.configMatrix)

        // Skip tests that fall outside the file's declared Spark version range.
        val skip = skipReason(parsed)

        if (combinations.size <= 1) {
          // No matrix or single combination
          test(s"sql-file: $relativePath") {
            skip match {
              case Some(reason) =>
                logInfo(s"SKIPPED ($reason): $relativePath")
              case None =>
                val effectiveConfigs =
                  parsed.configs ++ combinations.headOption.getOrElse(Seq.empty)
                runTestFile(relativePath, parsed.copy(configs = effectiveConfigs))
            }
          }
        } else {
          // Multiple combinations: generate one test per combination
          combinations.foreach { matrixConfigs =>
            val label = matrixConfigs.map { case (k, v) => s"$k=$v" }.mkString(", ")
            test(s"sql-file: $relativePath [$label]") {
              skip match {
                case Some(reason) =>
                  logInfo(s"SKIPPED ($reason): $relativePath")
                case None =>
                  runTestFile(
                    relativePath,
                    parsed.copy(configs = parsed.configs ++ matrixConfigs))
              }
            }
          }
        }
    }
  }
}
