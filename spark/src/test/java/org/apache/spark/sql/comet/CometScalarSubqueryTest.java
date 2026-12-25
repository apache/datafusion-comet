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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import org.junit.Test;

import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.apache.spark.sql.execution.ScalarSubquery;

import org.apache.comet.CometRuntimeException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class CometScalarSubqueryTest {

  @Test
  public void missingSubqueryReportsNotFound() {
    long planId = -1001L;
    ScalarSubquery registered = new ScalarSubquery(null, new ExprId(10L, UUID.randomUUID()));
    CometScalarSubquery.setSubquery(planId, registered);
    try {
      CometRuntimeException missingId =
          assertThrows(CometRuntimeException.class, () -> CometScalarSubquery.isNull(planId, 11L));
      assertEquals("Subquery 11 not found for plan " + planId + ".", missingId.getMessage());
    } finally {
      CometScalarSubquery.removeSubquery(planId, registered);
    }

    CometRuntimeException afterRemove =
        assertThrows(CometRuntimeException.class, () -> CometScalarSubquery.isNull(planId, 10L));
    assertEquals("Subquery 10 not found for plan " + planId + ".", afterRemove.getMessage());
  }

  @Test
  public void removeKeepsOtherSubqueriesOfThePlan() {
    CometScalarSubquery.SubqueryMap<String> map = new CometScalarSubquery.SubqueryMap<>();
    map.put(1, 10, "a");
    map.put(1, 11, "b");

    map.remove(1, 10);
    assertNull(map.get(1, 10));
    assertEquals("b", map.get(1, 11));

    map.remove(1, 11);
    assertNull(map.get(1, 11));
    assertNull(map.get(2, 10));
  }

  /** The outer map resizes while it grows, so each round starts from a fresh map. */
  @Test(timeout = 60000)
  public void readsFindARegisteredPlanWhileOtherPlansComeAndGo() throws Exception {
    long plan = 1;
    long id = 7;
    Object subquery = new Object();
    AtomicReference<CometScalarSubquery.SubqueryMap<Object>> current = new AtomicReference<>();
    AtomicBoolean stop = new AtomicBoolean();
    LongAdder reads = new LongAdder();
    LongAdder failed = new LongAdder();

    List<Thread> readers = new ArrayList<>();
    for (int r = 0; r < 8; r++) {
      Thread reader =
          new Thread(
              () -> {
                while (!stop.get()) {
                  CometScalarSubquery.SubqueryMap<Object> map = current.get();
                  if (map == null) {
                    continue;
                  }
                  try {
                    if (map.get(plan, id) != subquery) {
                      failed.increment();
                    }
                  } catch (RuntimeException e) {
                    failed.increment();
                  }
                  reads.increment();
                }
              });
      reader.setDaemon(true);
      reader.start();
      readers.add(reader);
    }

    try {
      for (int round = 0; round < 10000; round++) {
        CometScalarSubquery.SubqueryMap<Object> map = new CometScalarSubquery.SubqueryMap<>();
        map.put(plan, id, subquery);
        current.set(map);
        for (long other = 100; other < 164; other++) {
          map.put(other, id, subquery);
        }
        for (long other = 100; other < 164; other++) {
          map.remove(other, id);
        }
        assertSame(subquery, map.get(plan, id));
      }
    } finally {
      stop.set(true);
      for (Thread reader : readers) {
        reader.join();
      }
    }

    assertTrue(reads.sum() > 0);
    assertEquals("reads that missed the registered plan or threw", 0, failed.sum());
  }
}
