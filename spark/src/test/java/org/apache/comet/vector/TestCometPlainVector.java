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

package org.apache.comet.vector;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.junit.Test;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.IntervalMonthDayNanoVector;
import org.apache.arrow.vector.LargeVarBinaryVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.NullVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TestCometPlainVector {

  @Test
  public void testGetUTF8StringWithVariableWidthVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      VarCharVector vector = new VarCharVector("strings", allocator);
      vector.allocateNew();
      vector.setSafe(0, bytes("alpha"));
      vector.setSafe(1, bytes(""));
      vector.setSafe(2, bytes("spark"));
      vector.setValueCount(4); // row 3 is null (validity bit not set)

      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        assertEquals("alpha", cv.getUTF8String(0).toString());
        assertEquals("", cv.getUTF8String(1).toString());
        assertEquals("spark", cv.getUTF8String(2).toString());
        assertNull(cv.getUTF8String(3));
      }
    }
  }

  @Test
  public void testGetBinaryWithVariableWidthVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      VarBinaryVector vector = new VarBinaryVector("bytes", allocator);
      vector.allocateNew();
      vector.setSafe(0, new byte[] {1, 2, 3}, 0, 3);
      vector.setSafe(1, new byte[0], 0, 0);
      vector.setSafe(2, new byte[] {4, 5}, 0, 2);
      vector.setValueCount(4); // row 3 is null (validity bit not set)

      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        assertArrayEquals(new byte[] {1, 2, 3}, cv.getBinary(0));
        assertArrayEquals(new byte[0], cv.getBinary(1));
        assertArrayEquals(new byte[] {4, 5}, cv.getBinary(2));
        assertNull(cv.getBinary(3));
      }
    }
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  @Test
  public void testIsNullAtSequentialAcrossValidityBytes() {
    // 20 rows spans three validity bytes; mixing nulls and non-nulls across byte boundaries
    // forces a cache miss on every 8th row.
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      IntVector vector = new IntVector("ints", allocator);
      vector.allocateNew(20);
      for (int i = 0; i < 20; i++) {
        if (i % 3 == 0) {
          vector.setNull(i);
        } else {
          vector.setSafe(i, i * 10);
        }
      }
      vector.setValueCount(20);

      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        for (int i = 0; i < 20; i++) {
          boolean expectedNull = (i % 3 == 0);
          assertEquals("row " + i, expectedNull, cv.isNullAt(i));
          if (!expectedNull) {
            assertEquals("row " + i, i * 10, cv.getInt(i));
          }
        }
        for (int i = 19; i >= 0; i--) {
          assertEquals("row " + i, (i % 3 == 0), cv.isNullAt(i));
        }
      }
    }
  }

  @Test
  public void testGetUTF8StringWithLargeVariableWidthVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      LargeVarCharVector vector = new LargeVarCharVector("large_strings", allocator);
      vector.allocateNew();
      vector.setSafe(0, bytes("alpha"));
      vector.setSafe(1, bytes(""));
      vector.setSafe(2, bytes("comet"));
      vector.setValueCount(4); // row 3 is null

      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        assertEquals("alpha", cv.getUTF8String(0).toString());
        assertEquals("", cv.getUTF8String(1).toString());
        assertEquals("comet", cv.getUTF8String(2).toString());
        assertNull(cv.getUTF8String(3));
      }
    }
  }

  @Test
  public void testGetBinaryWithLargeVariableWidthVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      LargeVarBinaryVector vector = new LargeVarBinaryVector("large_bytes", allocator);
      vector.allocateNew();
      vector.setSafe(0, new byte[] {1, 2, 3}, 0, 3);
      vector.setSafe(1, new byte[0], 0, 0);
      vector.setSafe(2, new byte[] {4, 5}, 0, 2);
      vector.setValueCount(4); // row 3 is null

      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        assertArrayEquals(new byte[] {1, 2, 3}, cv.getBinary(0));
        assertArrayEquals(new byte[0], cv.getBinary(1));
        assertArrayEquals(new byte[] {4, 5}, cv.getBinary(2));
        assertNull(cv.getBinary(3));
      }
    }
  }

  @Test
  public void testFixedSizeBinaryAndUuidVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      FixedSizeBinaryVector fixed = new FixedSizeBinaryVector("fixed", allocator, 3);
      fixed.allocateNew(3);
      fixed.setSafe(0, bytes("abc"));
      fixed.setNull(1);
      fixed.setSafe(2, new byte[] {10, 20, 30});
      fixed.setValueCount(3);

      try (CometPlainVector cv = new CometPlainVector(fixed, false)) {
        assertEquals("abc", cv.getUTF8String(0).toString());
        assertArrayEquals(bytes("abc"), cv.getBinary(0));
        assertNull(cv.getUTF8String(1));
        assertNull(cv.getBinary(1));
        assertArrayEquals(new byte[] {10, 20, 30}, cv.getBinary(2));
      }

      UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
      byte[] uuidBytes =
          ByteBuffer.allocate(16)
              .order(ByteOrder.BIG_ENDIAN)
              .putLong(uuid.getMostSignificantBits())
              .putLong(uuid.getLeastSignificantBits())
              .array();
      FixedSizeBinaryVector uuidVector = new FixedSizeBinaryVector("uuid", allocator, 16);
      uuidVector.allocateNew(2);
      uuidVector.setSafe(0, uuidBytes);
      uuidVector.setNull(1);
      uuidVector.setValueCount(2);

      try (CometPlainVector cv = new CometPlainVector(uuidVector, true)) {
        assertEquals(uuid.toString(), cv.getUTF8String(0).toString());
        assertArrayEquals(uuidBytes, cv.getBinary(0));
        assertNull(cv.getUTF8String(1));
        assertNull(cv.getBinary(1));
      }
    }
  }

  @Test
  public void testNullVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      NullVector vector = new NullVector("nulls", 3);
      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        for (int i = 0; i < 3; i++) {
          assertTrue(cv.isNullAt(i));
          assertNull(cv.getUTF8String(i));
          assertNull(cv.getBinary(i));
        }
      }
    }
  }

  @Test
  public void testIntervalMonthDayNanoVector() {
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      IntervalMonthDayNanoVector vector = new IntervalMonthDayNanoVector("intervals", allocator);
      vector.allocateNew(2);
      vector.setSafe(0, 2, 3, 5_000L);
      vector.setNull(1);
      vector.setValueCount(2);

      try (CometPlainVector cv = new CometPlainVector(vector, false)) {
        assertEquals(2, cv.getChild(0).getInt(0));
        assertEquals(3, cv.getChild(1).getInt(0));
        assertEquals(5L, cv.getChild(2).getLong(0));
        assertTrue(cv.getChild(0).isNullAt(1));
        assertTrue(cv.getChild(1).isNullAt(1));
        assertTrue(cv.getChild(2).isNullAt(1));
      }
    }
  }
}
