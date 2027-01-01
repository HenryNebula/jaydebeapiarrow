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

package org.jaydebeapiarrow.extension;

import java.math.RoundingMode;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import java.util.logging.Logger;

import org.apache.arrow.adapter.jdbc.JdbcParameterBinder;
import org.apache.arrow.adapter.jdbc.JdbcToArrowConfig;
import org.apache.arrow.adapter.jdbc.JdbcToArrowConfigBuilder;
import org.apache.arrow.adapter.jdbc.binder.DateDayBinder;
import org.apache.arrow.adapter.jdbc.binder.DateMilliBinder;
import org.apache.arrow.adapter.jdbc.binder.TimeStampBinder;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;

import org.jaydebeapiarrow.extension.binder.Time32BinderWithCalendar;
import org.jaydebeapiarrow.extension.binder.Time64BinderWithCalendar;
import org.jaydebeapiarrow.extension.consumer.OverriddenConsumer;

public class JDBCUtils {
    // Version 5 also distinguishes retained tables from transient batches.
    public static final int READER_API_VERSION = 5;

    private static final Logger logger = Logger.getLogger(JDBCUtils.class.getName());

    private static final Calendar utcCalendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

    /**
     * The caller owns both top-level C structs. The C Data release callbacks
     * own their contents, including references to the exported vector buffers.
     */
    public static void exportNextBatch(VectorSchemaRoot root, long arrayAddress,
                                       long schemaAddress) throws Exception {
        try (ArrowSchema schema = ArrowSchema.wrap(schemaAddress)) {
            Data.exportSchema(AllocatorSingleton.getExportAllocator(), root.getSchema(), null, schema);
        }
        exportNextBatch(root, arrayAddress);
    }

    /** Subsequent batches of a result set only need a new ArrowArray. */
    public static void exportNextBatch(VectorSchemaRoot root, long arrayAddress) {
        for (FieldVector vector : root.getFieldVectors()) {
            ensureEmptyOffsets(vector);
        }
        // A record batch is a struct with no null rows. Borrow the columns
        // by position (labels may repeat) to avoid unloading an IPC batch
        // and creating another set of vectors for every export.
        BufferAllocator allocator = AllocatorSingleton.getExportAllocator();
        try (ArrowArray array = ArrowArray.wrap(arrayAddress);
             StructVector view = new StructVector("", allocator,
                     FieldType.notNullable(ArrowType.Struct.INSTANCE), null) {
                 @Override
                 public List<FieldVector> getChildrenFromFields() {
                     return root.getFieldVectors();
                 }
             }) {
            view.loadFieldBuffers(new ArrowFieldNode(root.getRowCount(), 0),
                    Collections.singletonList(null));
            Data.exportVector(allocator, view, null, array);
        }
    }

    private static void ensureEmptyOffsets(FieldVector vector) {
        // Arrow 16 may export an uninitialized first offset for an empty
        // string/binary vector, including the child of an empty list.
        if (vector instanceof BaseVariableWidthVector && vector.getValueCount() == 0
                && vector.getOffsetBuffer().capacity() == 0) {
            ((BaseVariableWidthVector) vector).allocateNew(1L, 1);
        } else if (vector instanceof ListVector) {
            ensureEmptyOffsets(((ListVector) vector).getDataVector());
        }
    }

    public static void prepareStatementFromStream(long cStreamPointer, PreparedStatement statement, boolean isBatch) throws Exception {
        try (final ArrowArrayStream stream = ArrowArrayStream.wrap(cStreamPointer);
            BufferAllocator allocator = AllocatorSingleton.getChildAllocator();
            final ArrowReader input = Data.importArrayStream(allocator, stream)) {
            VectorSchemaRoot root = input.getVectorSchemaRoot();
            
            // Setup
            JdbcParameterBinder.Builder builder = JdbcParameterBinder.builder(statement, root);
            List<FieldVector> vectors = root.getFieldVectors();

            logger.fine("Preparing statement with " + vectors.size() + " parameters.");

            for (int i = 0; i < vectors.size(); i++) {
                FieldVector vector = vectors.get(i);
                int paramIndex = i + 1; // JDBC is 1-based
                
                // Check if the vector is a Timestamp type.
                // TimeStampBinder handles both naive (TimeStampMicroVector) and
                // timezone-aware (TimeStampMicroTZVector) vectors because both extend
                // TimeStampVector. It auto-detects the timezone via isZoned() and
                // selects the appropriate JDBC type. The UTC calendar ensures proper
                // TZ conversion on the JDBC side.
                if (vector instanceof TimeStampVector) {
                    // Instantiate your custom binder for this specific vector
                    builder.bind(paramIndex, new TimeStampBinder((TimeStampVector) vector, utcCalendar));
                    logger.fine("Binding TimestampVector at param index " + paramIndex);
                }
                else if (vector instanceof DateDayVector) {
                    // Date (Day precision - 32 bit)
                    builder.bind(paramIndex, new DateDayBinder((DateDayVector) vector, utcCalendar));
                }
                else if (vector instanceof DateMilliVector) {
                    // Date (Millisecond precision - 64 bit)
                    builder.bind(paramIndex, new DateMilliBinder((DateMilliVector) vector, utcCalendar));
                }
                else if (vector instanceof TimeSecVector) {
                    // Time (32-bit: Seconds or Milliseconds)
                    builder.bind(paramIndex, new Time32BinderWithCalendar((TimeSecVector) vector, utcCalendar));
                }
                else if (vector instanceof TimeMilliVector) {
                    // Time (32-bit: Seconds or Milliseconds)
                    builder.bind(paramIndex, new Time32BinderWithCalendar((TimeMilliVector) vector, utcCalendar));
                }
                else if (vector instanceof TimeMicroVector) {
                    // Time (64-bit: Microseconds or Nanoseconds)
                    builder.bind(paramIndex, new Time64BinderWithCalendar((TimeMicroVector) vector, utcCalendar));
                }
                else if (vector instanceof TimeNanoVector) {
                    // Time (64-bit: Microseconds or Nanoseconds)
                    builder.bind(paramIndex, new Time64BinderWithCalendar((TimeNanoVector) vector, utcCalendar));
                }
                else {
                    // Default behavior for non-temporal columns (Int, Varchar, etc.)
                    builder.bind(paramIndex, i);
                }
            }
            JdbcParameterBinder binder = builder.build();
            while (input.loadNextBatch()) {
                while (binder.next()) {
                    if (isBatch) {
                        statement.addBatch();
                    } else {
                        // For non-batch, we only bind the first row and return
                        return;
                    }
                }
                binder.reset();
            }
            logger.fine("Executing batch: " + statement.toString());
        }
        catch (Exception e) {
            logger.severe("Error preparing statement from stream: " + e.getMessage());
            throw e;
        }
    }

    /** Zero selects adaptive bulk reads. Positive sizes request a fixed window. */
    public static JdbcBatchIterator convertResultSetToIterator(ResultSet resultSet, int batchSize)
            throws Exception {
        return convertResultSetToIterator(resultSet, batchSize, 0);
    }

    /** A positive byte target makes batchSize a ceiling even on fixed-window reads. */
    public static JdbcBatchIterator convertResultSetToIterator(
            ResultSet resultSet, int batchSize, int batchBytes) throws Exception {
        if (batchBytes < 0) throw new IllegalArgumentException("Negative Arrow byte target");
        boolean adaptive = batchSize == 0;
        // Each exported batch can outlive its cursor. The shared read allocator
        // accounts for the buffers until their last Python reference is gone.
        BufferAllocator allocator = AllocatorSingleton.getExportAllocator();
        ExplicitTypeMapper typeMapper = new ExplicitTypeMapper(resultSet);
        OverriddenConsumer consumer = new OverriddenConsumer();
        JdbcToArrowConfig config = (
            new JdbcToArrowConfigBuilder()
            .setAllocator(allocator)
            .setCalendar(utcCalendar)
            .setTargetBatchSize(adaptive ? JdbcBatchIterator.MAX_BULK_ROWS : batchSize)
            .setBigDecimalRoundingMode(RoundingMode.HALF_UP)
            .setExplicitTypesByColumnIndex(typeMapper.columns)
            .setArraySubTypeByColumnIndexMap(typeMapper.arrayElements)
            .setJdbcToArrowTypeConverter(consumer::getJdbcToArrowTypeConverter)
            .setJdbcConsumerGetter(OverriddenConsumer::getConsumer)
            .build()
        );
        return new JdbcBatchIterator(resultSet, config, batchSize, typeMapper.decimalCandidates,
                batchBytes);
    }

}
