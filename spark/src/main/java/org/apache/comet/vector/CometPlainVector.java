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
import java.util.UUID;

import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.util.TransferPair;
import org.apache.parquet.Preconditions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * A {@link CometDecodedVector} for scalar (non-dictionary, non-complex) columns.
 *
 * <p>Reads values directly from the Arrow data buffer via {@link Platform} unsafe operations rather
 * than Arrow's per-element getters. This is the hot path for native execution output. Optionally
 * decodes 16-byte FixedSizeBinary values as Java {@link UUID}s when {@code isUuid} is set.
 */
public class CometPlainVector extends CometDecodedVector {
  private enum VectorKind {
    NULL,
    FIXED_WIDTH,
    VARIABLE_WIDTH,
    // 64-bit offsets (LargeVarChar / LargeVarBinary); PyArrow UDFs can hand back large_string /
    // large_binary columns.
    LARGE_VARIABLE_WIDTH,
    OTHER
  }

  private final VectorKind vectorKind;
  private final long valueBufferAddress;
  private final long offsetBufferAddress;
  private final ColumnVector[] intervalChildren;

  private byte booleanByteCache;
  private int booleanByteCacheIndex = -1;

  public CometPlainVector(ValueVector vector) {
    this(vector, false);
  }

  public CometPlainVector(ValueVector vector, boolean isUuid) {
    super(vector, vector.getField(), isUuid);
    if (vector instanceof NullVector) {
      // NullType doesn't have a data buffer.
      this.vectorKind = VectorKind.NULL;
      this.valueBufferAddress = -1L;
      this.offsetBufferAddress = -1L;
    } else if (vector instanceof BaseFixedWidthVector) {
      this.vectorKind = VectorKind.FIXED_WIDTH;
      this.valueBufferAddress = vector.getDataBuffer().memoryAddress();
      this.offsetBufferAddress = -1L;
    } else if (vector instanceof BaseVariableWidthVector) {
      this.vectorKind = VectorKind.VARIABLE_WIDTH;
      this.valueBufferAddress = vector.getDataBuffer().memoryAddress();
      this.offsetBufferAddress =
          ((BaseVariableWidthVector) vector).getOffsetBuffer().memoryAddress();
    } else if (vector instanceof BaseLargeVariableWidthVector) {
      this.vectorKind = VectorKind.LARGE_VARIABLE_WIDTH;
      this.valueBufferAddress = vector.getDataBuffer().memoryAddress();
      this.offsetBufferAddress =
          ((BaseLargeVariableWidthVector) vector).getOffsetBuffer().memoryAddress();
    } else {
      this.vectorKind = VectorKind.OTHER;
      this.valueBufferAddress = vector.getDataBuffer().memoryAddress();
      this.offsetBufferAddress = -1L;
    }
    if (vector instanceof IntervalMonthDayNanoVector) {
      this.intervalChildren =
          new ColumnVector[] {
            new IntervalChildVector(this, 0),
            new IntervalChildVector(this, 1),
            new IntervalChildVector(this, 2)
          };
    } else {
      this.intervalChildren = null;
    }
  }

  @Override
  public boolean getBoolean(int rowId) {
    int byteIndex = rowId >> 3;
    if (byteIndex != booleanByteCacheIndex) {
      booleanByteCache = getByte(byteIndex);
      booleanByteCacheIndex = byteIndex;
    }
    return ((booleanByteCache >> (rowId & 7)) & 1) == 1;
  }

  @Override
  public byte getByte(int rowId) {
    return Platform.getByte(null, valueBufferAddress + rowId);
  }

  @Override
  public short getShort(int rowId) {
    return Platform.getShort(null, valueBufferAddress + rowId * 2L);
  }

  @Override
  public int getInt(int rowId) {
    return Platform.getInt(null, valueBufferAddress + rowId * 4L);
  }

  @Override
  public long getLong(int rowId) {
    return Platform.getLong(null, valueBufferAddress + rowId * 8L);
  }

  @Override
  public long getLongDecimal(int rowId) {
    return Platform.getLong(null, valueBufferAddress + rowId * 16L);
  }

  @Override
  public float getFloat(int rowId) {
    return Platform.getFloat(null, valueBufferAddress + rowId * 4L);
  }

  @Override
  public double getDouble(int rowId) {
    return Platform.getDouble(null, valueBufferAddress + rowId * 8L);
  }

  @Override
  public UTF8String getUTF8String(int rowId) {
    if (isNullAt(rowId)) return null;
    switch (vectorKind) {
      case VARIABLE_WIDTH:
        {
          int offset = Platform.getInt(null, offsetBufferAddress + rowId * 4L);
          int length = Platform.getInt(null, offsetBufferAddress + (rowId + 1L) * 4L) - offset;
          return UTF8String.fromAddress(null, valueBufferAddress + offset, length);
        }
      case LARGE_VARIABLE_WIDTH:
        {
          long offset = Platform.getLong(null, offsetBufferAddress + rowId * 8L);
          int length =
              (int) (Platform.getLong(null, offsetBufferAddress + (rowId + 1L) * 8L) - offset);
          return UTF8String.fromAddress(null, valueBufferAddress + offset, length);
        }
      case FIXED_WIDTH:
        {
          BaseFixedWidthVector fixedWidthVector = (BaseFixedWidthVector) valueVector;
          int length = fixedWidthVector.getTypeWidth();
          long offset = (long) rowId * length;
          byte[] result = new byte[length];
          Platform.copyMemory(
              null, valueBufferAddress + offset, result, Platform.BYTE_ARRAY_OFFSET, length);

          if (!isUuid) {
            return UTF8String.fromBytes(result);
          } else {
            return UTF8String.fromString(convertToUuid(result).toString());
          }
        }
      default:
        throw new IllegalStateException("Unsupported UTF8 vector type: " + valueVector.getName());
    }
  }

  @Override
  public byte[] getBinary(int rowId) {
    if (isNullAt(rowId)) return null;
    long offset;
    int length;
    switch (vectorKind) {
      case VARIABLE_WIDTH:
        int intOffset = Platform.getInt(null, offsetBufferAddress + rowId * 4L);
        offset = intOffset;
        length = Platform.getInt(null, offsetBufferAddress + (rowId + 1L) * 4L) - intOffset;
        break;
      case LARGE_VARIABLE_WIDTH:
        offset = Platform.getLong(null, offsetBufferAddress + rowId * 8L);
        length = (int) (Platform.getLong(null, offsetBufferAddress + (rowId + 1L) * 8L) - offset);
        break;
      case FIXED_WIDTH:
        BaseFixedWidthVector fixedWidthVector = (BaseFixedWidthVector) valueVector;
        length = fixedWidthVector.getTypeWidth();
        offset = (long) rowId * length;
        break;
      default:
        throw new IllegalStateException("Unsupported binary vector type: " + valueVector.getName());
    }
    byte[] result = new byte[length];
    Platform.copyMemory(
        null, valueBufferAddress + offset, result, Platform.BYTE_ARRAY_OFFSET, length);
    return result;
  }

  @Override
  public ColumnVector getChild(int ordinal) {
    if (intervalChildren == null || ordinal < 0 || ordinal >= intervalChildren.length) {
      return super.getChild(ordinal);
    }
    return intervalChildren[ordinal];
  }

  @Override
  public CDataDictionaryProvider getDictionaryProvider() {
    return null;
  }

  @Override
  public boolean isNullAt(int rowId) {
    return vectorKind == VectorKind.NULL || super.isNullAt(rowId);
  }

  @Override
  public CometVector slice(int offset, int length) {
    TransferPair tp = this.valueVector.getTransferPair(this.valueVector.getAllocator());
    tp.splitAndTransfer(offset, length);

    return new CometPlainVector(tp.getTo());
  }

  private static UUID convertToUuid(byte[] buf) {
    Preconditions.checkArgument(buf.length == 16, "UUID require 16 bytes");
    ByteBuffer bb = ByteBuffer.wrap(buf);
    bb.order(ByteOrder.BIG_ENDIAN);
    long mostSigBits = bb.getLong();
    long leastSigBits = bb.getLong();
    return new UUID(mostSigBits, leastSigBits);
  }

  private static final class IntervalChildVector extends CometVector {
    private final CometPlainVector parent;
    private final int ordinal;

    private IntervalChildVector(CometPlainVector parent, int ordinal) {
      super(ordinal == 2 ? DataTypes.LongType : DataTypes.IntegerType);
      this.parent = parent;
      this.ordinal = ordinal;
    }

    @Override
    public int getInt(int rowId) {
      return Platform.getInt(null, parent.valueBufferAddress + rowId * 16L + ordinal * 4L);
    }

    @Override
    public long getLong(int rowId) {
      return Platform.getLong(null, parent.valueBufferAddress + rowId * 16L + 8L) / 1000L;
    }

    @Override
    public boolean isNullAt(int rowId) {
      return parent.isNullAt(rowId);
    }

    @Override
    public boolean hasNull() {
      return parent.hasNull();
    }

    @Override
    public int numNulls() {
      return parent.numNulls();
    }

    @Override
    public int numValues() {
      return parent.numValues();
    }

    @Override
    public ValueVector getValueVector() {
      return parent.getValueVector();
    }

    @Override
    public CometVector slice(int offset, int length) {
      throw new UnsupportedOperationException("Interval child vectors cannot be sliced");
    }

    @Override
    public void close() {}
  }
}
