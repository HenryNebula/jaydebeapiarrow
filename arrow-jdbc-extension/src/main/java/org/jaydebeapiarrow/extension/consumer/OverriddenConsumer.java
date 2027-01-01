/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.jaydebeapiarrow.extension.consumer;

import java.math.RoundingMode;
import java.sql.ResultSetMetaData;
import java.sql.Types;

import org.apache.arrow.adapter.jdbc.JdbcFieldInfo;
import org.apache.arrow.adapter.jdbc.JdbcToArrowConfig;
import org.apache.arrow.adapter.jdbc.JdbcToArrowUtils;
import org.apache.arrow.adapter.jdbc.consumer.JdbcConsumer;

import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.TimeUnit;

public class OverriddenConsumer {

    /** Preserve unsigned widths even though JDBC uses signed type codes. */
    public static final class UnsignedInteger extends JdbcFieldInfo {
        private final ArrowType.Int type;

        public UnsignedInteger(int jdbcType) {
            super(jdbcType, ResultSetMetaData.columnNullable, 0, 0);
            int width;
            switch (jdbcType) {
                case Types.TINYINT: width = 8; break;
                case Types.SMALLINT: width = 16; break;
                case Types.INTEGER: width = 32; break;
                case Types.BIGINT: width = 64; break;
                default: throw new IllegalArgumentException("Expected an integer type");
            }
            type = new ArrowType.Int(width, false);
        }
    }

    public ArrowType getJdbcToArrowTypeConverter(final JdbcFieldInfo fieldInfo) {
        if (fieldInfo instanceof UnsignedInteger) return ((UnsignedInteger) fieldInfo).type;
        switch (fieldInfo.getJdbcType()) {
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
            case Types.TIMESTAMP:
                return new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
            case Types.DECIMAL:
            case Types.NUMERIC:
                int precision = fieldInfo.getPrecision();
                int scale = fieldInfo.getScale();
                // No declared precision (unbounded/unknown): transfer as
                // utf8, mirroring ExplicitTypeMapper's unbounded-decimal
                // policy; the Python side rebuilds exact Decimals from the
                // strings. See issue #121.
                if (precision <= 0) {
                    return new ArrowType.Utf8();
                }
                // A negative SQL scale adds integer places. A scale above
                // the precision adds leading fractional zeroes. Clamping
                // either to the declared precision would round valid values.
                long width = Math.max(precision - Math.min(0L, scale), scale);
                if (width > DecimalConsumer.DECIMAL256_MAX_PRECISION) {
                    return new ArrowType.Utf8();
                }
                return new ArrowType.Decimal((int) width, Math.max(0, scale), width > 38 ? 256 : 128);
            default:
                return JdbcToArrowUtils.getArrowTypeFromJdbcType(fieldInfo, null);
        }
    }

    public static JdbcConsumer getConsumer(ArrowType arrowType, int columnIndex, boolean nullable,
                                    FieldVector vector, JdbcToArrowConfig config) {

        switch (arrowType.getTypeID()) {
            /*
             * We override Date, Time, and Timestamp consumers because the default consumers
             * in the Apache Arrow JDBC library do not provide the specific precision or
             * calendar-based conversion logic we require.
             * 
             * Most notably, the standard Timestamp consumer does not handle microsecond
             * precision natively in the way this project expects, and our custom 
             * implementations ensure consistent behavior across different JDBC drivers.
             */
            case Date:
                return DateConsumer.createConsumer((DateDayVector) vector, columnIndex, nullable,
                        JdbcToArrowUtils.getUtcCalendar());
            case Time:
                return TimeConsumer.createConsumer((TimeMilliVector) vector, columnIndex, nullable);
            case Timestamp:
                if (((ArrowType.Timestamp) arrowType).getTimezone() == null) {
                    return TimestampConsumer.createConsumer((TimeStampMicroVector) vector, columnIndex, nullable);
                }
                else {
                    return TimestampTZConsumer.createConsumer((TimeStampMicroTZVector) vector,
                            columnIndex, nullable, JdbcToArrowUtils.getUtcCalendar());
                }
            case List:
                // Arrow JDBC's default array reader expects millisecond timestamps.
                // This mapper creates microsecond vectors for scalar and array fields.
                ListVector list = (ListVector) vector;
                FieldVector child = list.getDataVector();
                if (child instanceof IntVector || child instanceof BigIntVector
                        || child instanceof Float4Vector || child instanceof Float8Vector
                        || child instanceof BitVector || child instanceof VarCharVector
                        || child instanceof SmallIntVector || child instanceof TinyIntVector
                        || child instanceof VarBinaryVector) {
                    return new ScalarArrayConsumer(list, columnIndex);
                }
                ArrowType element = child.getField().getType();
                // JDBC returns (index, value) pairs. Keep Arrow's scalar conversions
                // and our microsecond timestamp reader, but also free the SQL array.
                JdbcConsumer<?> elements = element instanceof ArrowType.Timestamp
                        ? getConsumer(element, 2, true, child, config)
                        : JdbcToArrowUtils.getConsumer(element, 2, child.getField().isNullable(), child, config);
                return JdbcArrayConsumer.nested(list, columnIndex, elements);
            case Decimal:
                ArrowType.Decimal decimalType = (ArrowType.Decimal) arrowType;
                return DecimalConsumer.createConsumer(
                        vector, columnIndex, nullable,
                        config.getBigDecimalRoundingMode() != null
                                ? config.getBigDecimalRoundingMode()
                                : RoundingMode.HALF_UP,
                        decimalType.getScale(),
                        decimalType.getPrecision());
            default:
                return JdbcToArrowUtils.getConsumer(arrowType, columnIndex, nullable, vector, config);
        }
    }
}
