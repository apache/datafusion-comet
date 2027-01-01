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

package org.apache.spark.sql.comet;

import java.util.UUID;

import org.junit.Test;

import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.execution.ScalarSubquery;

import org.apache.comet.CometRuntimeException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class CometScalarSubqueryTest {

  @Test
  public void missingSubqueryReportsNotFound() {
    long planId = -1001L;
    ScalarSubquery registered = new ScalarSubquery(null, new ExprId(10L, UUID.randomUUID()));
    CometScalarSubquery.setSubquery(planId, registered);
    try {
      assertNotFound(planId, 11L);
      assertNotFound(planId - 1, 10L);
    } finally {
      CometScalarSubquery.removeSubquery(planId, registered);
    }

    assertNotFound(planId, 10L);
  }

  private static void assertNotFound(long planId, long id) {
    CometRuntimeException error =
        assertThrows(CometRuntimeException.class, () -> CometScalarSubquery.isNull(planId, id));
    assertEquals("Subquery " + id + " not found for plan " + planId + ".", error.getMessage());
  }
}
