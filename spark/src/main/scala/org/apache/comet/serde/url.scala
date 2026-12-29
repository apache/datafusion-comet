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

package org.apache.comet.serde

import org.apache.spark.sql.catalyst.expressions.{Attribute, ParseUrl}

import org.apache.comet.serde.QueryPlanSerde.{exprToProtoInternal, scalarFunctionExprToProto}

object CometParseUrl extends CometExpressionSerde[ParseUrl] {

  override def getCompatibleNotes(): Seq[String] = Seq(
    "On JDK 17 and earlier, Spark fails with `NumberFormatException` on an IPv6 literal whose " +
      "embedded IPv4 address has an octet above 2147483647, such as " +
      "`[::1.2.3.99999999999]`. Comet returns NULL, or raises `INVALID_URL` from `parse_url` " +
      "in ANSI mode.")

  override def convert(
      expr: ParseUrl,
      inputs: Seq[Attribute],
      binding: Boolean): Option[ExprOuterClass.Expr] = {
    val funcName = if (expr.failOnError) "parse_url" else "try_parse_url"
    val childExprs = expr.children.map(exprToProtoInternal(_, inputs, binding))
    val optExpr = scalarFunctionExprToProto(funcName, childExprs: _*)
    optExpr
  }
}
