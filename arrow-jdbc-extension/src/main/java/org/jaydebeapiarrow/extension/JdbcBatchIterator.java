package org.jaydebeapiarrow.extension;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import org.apache.arrow.adapter.jdbc.JdbcToArrowConfig;
import org.apache.arrow.adapter.jdbc.JdbcToArrowUtils;
import org.apache.arrow.adapter.jdbc.consumer.JdbcConsumer;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.ValueVectorUtility;

/**
 * Read one independent batch at a time using Arrow's JDBC schema and consumers.
 * The cursor owns the ResultSet. The caller owns each returned root, whose
 * buffers may still be referenced by Python long after the cursor closes.
 */
public final class JdbcBatchIterator implements Iterator<VectorSchemaRoot>, AutoCloseable {
    static final int MAX_BULK_ROWS = 32768;
    private static final int INITIAL_ROWS = 1024;
    private static final int MIN_COMPACT_BYTES = 64 * 1024;
    private static final int MAX_CELLS = 131072;
    private static final long TARGET_BYTES = 8L * 1024 * 1024;
    private static final long TEXT_COLUMN_BYTES = 1024L * 1024;

    /** Reusable column metadata, with no ResultSet, read buffers or position. */
    public static final class ReadPlan {
        private final JdbcToArrowConfig config;
        private final Schema schema;
        private final int[] decimalCandidates;
        private final JdbcFormat[] formats;
        private final int batchBytes;

        private ReadPlan(ResultSet result, JdbcToArrowConfig config, int[] decimalCandidates,
                         int batchBytes) throws SQLException {
            this.config = config;
            this.batchBytes = batchBytes;
            this.decimalCandidates = decimalCandidates;
            ResultSetMetaData meta = result.getMetaData();
            schema = JdbcToArrowUtils.jdbcToArrowSchema(meta, config);
            formats = JdbcFormat.inspect(result, meta);
        }

        /** Resume the same forward-only result after closing a partial stream. */
        public JdbcBatchIterator open(ResultSet result, int batchSize) {
            return new JdbcBatchIterator(result, this, batchSize);
        }
    }

    private final ReadPlan plan;
    private final ResultSet result;
    private final int[] bytesPerValue;
    private final int maxRows;
    private boolean adaptive;
    private long payload;
    private boolean measured;
    private byte[] binaryScratch;
    private Utf8Buffer textScratch;
    private int rows;
    private boolean done;

    JdbcBatchIterator(ResultSet result, JdbcToArrowConfig config, int batchSize,
                      int[] decimalCandidates, int batchBytes) throws SQLException {
        this(result, new ReadPlan(result, config, decimalCandidates, batchBytes), batchSize);
    }

    private JdbcBatchIterator(ResultSet result, ReadPlan plan, int batchSize) {
        this.result = result;
        this.plan = plan;
        adaptive = batchSize == 0 || plan.batchBytes != 0;
        int width = plan.schema.getFields().size();
        bytesPerValue = new int[width];
        // Unknown widths get a small starting allocation. A column of NULLs
        // or empty strings needs only offsets until a nonempty value arrives.
        Arrays.fill(bytesPerValue, -1);
        // Even the first adaptive window must respect the cell budget.
        // A very wide projection can have thousands of independent buffers.
        int limit = Math.max(1, MAX_CELLS / Math.max(1, width));
        if (plan.batchBytes != 0) limit = Math.min(limit, plan.config.getTargetBatchSize());
        maxRows = Math.min(limit, MAX_BULK_ROWS);
        rows = batchSize == 0 ? INITIAL_ROWS : batchSize;
        if (adaptive) rows = Math.min(rows, maxRows);
        if (rows < 1) {
            throw new IllegalArgumentException("Use zero for adaptive reads or a positive batch size");
        }
    }

    /** Continue from the same JDBC position after a small incremental fetch. */
    public void enableBulk() {
        adaptive = true;
        rows = Math.min(rows, maxRows);
    }

    /** One-based DECIMAL, NUMERIC and ARRAY positions to inspect from Python. */
    public int[] getDecimalCandidates() {
        return plan.decimalCandidates;
    }

    public ReadPlan getReadPlan() {
        return plan;
    }

    @Override
    public boolean hasNext() {
        return !done;
    }

    /**
     * Bound an incremental read by the outstanding fetchmany request.
     * A later fetchone must not inherit a previous large request. Keep
     * the small first window and variable-width safety target for both.
     */
    public VectorSchemaRoot readUpTo(int requested) {
        // Only the default arraysize uses readUpTo. Even a single-row
        // request can otherwise retain 1,024 very large binary values.
        enableBulk();
        rows = Math.min(rows, Math.max(requested, INITIAL_ROWS));
        return next();
    }

    /**
     * Read, export and close a root in a single JVM call. The exported C Data
     * references keep its column buffers alive until the consumer releases them.
     * A zero schema address reuses the schema from the first batch.
     * Only the table API requests compact storage for sparse buffers.
     */
    public boolean exportNext(long arrayAddress, long schemaAddress,
                              int requested, boolean compact) throws Exception {
        try (VectorSchemaRoot root = requested > 0 ? readUpTo(requested) : next()) {
            if (compact && adaptive && measured && root.getRowCount() > 0) {
                compactTableBuffers(root, done && 4L * root.getRowCount() < rows);
            }
            if (schemaAddress == 0) JDBCUtils.exportNextBatch(root, arrayAddress);
            else JDBCUtils.exportNextBatch(root, arrayAddress, schemaAddress);
            return hasNext();
        }
    }

    @Override
    public VectorSchemaRoot next() {
        if (done) {
            throw new NoSuchElementException();
        }
        VectorSchemaRoot root = VectorSchemaRoot.create(plan.schema, plan.config.getAllocator());
        try {
            // For empty results and exact batch multiples, export the schema
            // without allocating a full window of unused values.
            int count = readBatch(root);
            root.setRowCount(count);
            if (!done && adaptive) {
                resize(root, count);
            }
            return root;
        } catch (SQLException | IOException ex) {
            done = true;
            root.close();
            throw new RuntimeException(ex);
        } catch (RuntimeException | Error ex) {
            done = true;
            root.close();
            throw ex;
        }
    }

    /** Select JDBC getters by the resolved Arrow type, after vendor overrides. */
    private final class ColumnReader {
        private final FieldVector vector;
        private final int column;
        private final MinorType type;
        private final JdbcFormat format;
        private final char[] digits;
        private TimeUtils.TimestampReader timestamp;
        private JdbcConsumer<?> fallback;
        private long previousSize;
        private ArrowBuf data;
        private ArrowBuf offsets;
        private int used;

        ColumnReader(FieldVector vector, int column) {
            this.vector = vector;
            this.column = column;
            type = vector.getMinorType();
            format = plan.formats == null ? null : plan.formats[column];
            digits = format == JdbcFormat.TEXT_DOUBLE ? new char[32] : null;
            // The fixed-width buffers hold the entire window, so their
            // addresses remain stable. Start valid and clear only SQL NULLs.
            switch (type) {
                case INT:
                case BIGINT:
                case SMALLINT:
                case TINYINT:
                case UINT1:
                case UINT2:
                case UINT4:
                case UINT8:
                case FLOAT4:
                case FLOAT8:
                    data = vector.getDataBuffer();
                    vector.getValidityBuffer().setOne(0, (rows + 7L) >>> 3);
                    break;
                case VARCHAR:
                case VARBINARY:
                    // The offset and validity buffers also cover the whole
                    // batch. Only the data buffer may grow during reads.
                    data = vector.getDataBuffer();
                    offsets = vector.getOffsetBuffer();
                    offsets.setInt(0, 0);
                    vector.getValidityBuffer().setOne(0, (rows + 7L) >>> 3);
                    break;
                default:
                    break;
            }
        }

        private void append(byte[] source, int length) {
            int end = Math.addExact(used, length);
            if (end > data.capacity()) {
                ((BaseVariableWidthVector) vector).reallocDataBuffer(end);
                data = vector.getDataBuffer();
            }
            data.setBytes(used, source, 0, length);
            used = end;
            payload += length;
        }

        private void finishValue(int row) {
            // Every value needs an end offset, even a NULL between two
            // nonempty values. Otherwise the next value overwrites data.
            offsets.setInt(4L * (row + 1), used);
            ((BaseVariableWidthVector) vector).setLastSet(row);
        }

        private void readBytes(int row) throws SQLException {
            byte[] bytes = result.getBytes(column);
            if (bytes == null) vector.setNull(row);
            else append(bytes, bytes.length);
            finishValue(row);
        }

        private void readTimestamp(int row) throws SQLException {
            byte[] bytes = result.getBytes(column);
            if (bytes == null) return;
            long micros = format.timestamp(bytes);
            if (micros == JdbcFormat.FALLBACK) {
                if (timestamp == null) timestamp = new TimeUtils.TimestampReader(null);
                micros = timestamp.read(result, column);
                if (!TimeUtils.isPresent(result, micros)) return;
            }
            ((TimeStampMicroVector) vector).set(row, micros);
        }

        private void readBinary(int row) throws SQLException, IOException {
            // A JDBC stream can be invalidated by the next getter. Drain it
            // here, sharing a single scratch buffer across all BLOB columns.
            try (InputStream input = result.getBinaryStream(column)) {
                if (input == null) {
                    vector.setNull(row);
                } else {
                    if (binaryScratch == null) binaryScratch = new byte[16384];
                    int length;
                    while ((length = input.read(binaryScratch)) != -1) {
                        append(binaryScratch, length);
                    }
                }
            }
            finishValue(row);
        }

        private void readUnsigned(int row) throws SQLException {
            // Signed JDBC getters reject the upper half of an unsigned
            // range. Store the low bits in Arrow's matching unsigned type.
            if (type == MinorType.UINT8) {
                String value = result.getString(column);
                if (value == null) vector.setNull(row);
                else data.setLong(8L * row, Long.parseUnsignedLong(value));
                return;
            }
            long value = result.getLong(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
                return;
            }
            int width = type == MinorType.UINT1 ? 1 : type == MinorType.UINT2 ? 2 : 4;
            if ((value >>> (8 * width)) != 0) {
                throw new SQLException("Value outside unsigned integer range at column " + column);
            }
            if (width == 1) data.setByte(row, (byte) value);
            else if (width == 2) data.setShort(2L * row, (short) value);
            else data.setInt(4L * row, (int) value);
        }

        void read(int row) throws SQLException, IOException {
            // JDBC maps NULL to zero or false for primitive getters. Only
            // those values need the second call to wasNull(), which can
            // itself cross a native boundary. Strings return null directly.
            switch (type) {
                case INT: readInt(row); break;
                case BIGINT: readLong(row); break;
                case SMALLINT: readShort(row); break;
                case TINYINT: readByte(row); break;
                case FLOAT4: readFloat(row); break;
                case FLOAT8: readDouble(row); break;
                case BIT: readBoolean(row); break;
                case VARCHAR: readString(row); break;
                case VARBINARY:
                    if (format == JdbcFormat.BINARY) readBytes(row);
                    else readBinary(row);
                    break;
                case UINT1:
                case UINT2:
                case UINT4:
                case UINT8:
                    readUnsigned(row);
                    break;
                case TIMESTAMPMICRO:
                    if (format == JdbcFormat.ISO_TIMESTAMP || format == JdbcFormat.PG_TIMESTAMP) {
                        readTimestamp(row);
                    } else {
                        readFallback();
                    }
                    break;
                default:
                    readFallback();
            }
        }

        private void readInt(int row) throws SQLException {
            int value = result.getInt(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
            } else {
                data.setInt(4L * row, value);
            }
        }

        private void readLong(int row) throws SQLException {
            if (format == JdbcFormat.TEXT_LONG) {
                byte[] bytes = result.getBytes(column);
                if (bytes == null) vector.setNull(row);
                else data.setLong(8L * row, JdbcFormat.readLong(bytes, result, column));
                return;
            }
            long value = result.getLong(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
            } else {
                data.setLong(8L * row, value);
            }
        }

        private void readShort(int row) throws SQLException {
            short value = result.getShort(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
            } else {
                data.setShort(2L * row, value);
            }
        }

        private void readByte(int row) throws SQLException {
            byte value = result.getByte(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
            } else {
                data.setByte(row, value);
            }
        }

        private void readFloat(int row) throws SQLException {
            float value = result.getFloat(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
            } else {
                data.setFloat(4L * row, value);
            }
        }

        private void readDouble(int row) throws SQLException {
            if (format == JdbcFormat.TEXT_DOUBLE) {
                byte[] bytes = result.getBytes(column);
                if (bytes == null) vector.setNull(row);
                else data.setDouble(8L * row, JdbcFormat.readDouble(bytes, digits, result, column));
                return;
            }
            double value = result.getDouble(column);
            if (value == 0 && result.wasNull()) {
                vector.setNull(row);
            } else {
                data.setDouble(8L * row, value);
            }
        }

        private void readBoolean(int row) throws SQLException {
            boolean value = result.getBoolean(column);
            if (value || !result.wasNull()) {
                ((BitVector) vector).set(row, value ? 1 : 0);
            }
        }

        private void readString(int row) throws SQLException {
            if (format == JdbcFormat.UTF8) {
                readBytes(row);
                return;
            }
            if (format == JdbcFormat.ASCII) {
                // For non-ASCII text let Connector/J handle multibyte and
                // malformed input according to the connection's settings.
                byte[] bytes = result.getBytes(column);
                if (bytes == null || JdbcFormat.ascii(bytes)) {
                    if (bytes == null) vector.setNull(row);
                    else append(bytes, bytes.length);
                    finishValue(row);
                    return;
                }
            }
            String value = result.getString(column);
            if (value == null) {
                vector.setNull(row);
            } else {
                if (Utf8Buffer.use(value)) {
                    if (textScratch == null) textScratch = new Utf8Buffer();
                    int length = textScratch.encode(value);
                    if (length >= 0) {
                        append(textScratch.bytes, length);
                        finishValue(row);
                        return;
                    }
                }
                byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
                append(utf8, utf8.length);
            }
            finishValue(row);
        }

        private void readFallback() throws SQLException, IOException {
            if (fallback == null) {
                fallback = plan.config.getJdbcConsumerGetter().apply(
                        plan.schema.getFields().get(column - 1).getType(), column,
                        true, vector, plan.config);
            }
            fallback.consume(result);
            if (adaptive && type == MinorType.LIST) {
                long size = variableSize(vector);
                payload += size - previousSize;
                previousSize = size;
            }
        }
    }

    private static long variableSize(FieldVector vector) {
        // Include child offsets even for arrays of empty strings. A NULL
        // at the end can leave offsets unwritten until setRowCount().
        int elements = 0;
        long bytes = 0;
        while (vector instanceof ListVector) {
            ListVector list = (ListVector) vector;
            if (list.getLastSet() < 0) return bytes;
            if (elements > 0) bytes += 4L * (elements + 1L) + ((elements + 7L) >>> 3);
            elements = list.getElementEndIndex(list.getLastSet());
            vector = list.getDataVector();
        }
        if (vector instanceof BaseVariableWidthVector) {
            BaseVariableWidthVector data = (BaseVariableWidthVector) vector;
            bytes += 4L * (elements + 1L) + ((elements + 7L) >>> 3);
            return data.getLastSet() < 0 ? bytes : bytes + data.getEndOffset(data.getLastSet());
        }
        return bytes + vector.getBufferSizeFor(elements);
    }

    /** Reserve the fixed part of an explicitly sized window before allocating it.
     *  Count validity bits, boolean bits and offsets even on the first batch.
     *  The unused budget limits variable values without new work per row. */
    private long payloadBudget(VectorSchemaRoot root) {
        long bits = 0;
        // Allow each validity bitmap to round up to a byte.
        long available = (long) plan.batchBytes - root.getFieldVectors().size();
        boolean variable = false;
        for (FieldVector vector : root.getFieldVectors()) {
            if (vector instanceof BaseFixedWidthVector) {
                int width = ((BaseFixedWidthVector) vector).getTypeWidth();
                bits += 1L + Math.max(1, width * Byte.SIZE);
                if (width == 0) --available; // packed boolean data
            } else if (vector instanceof BaseVariableWidthVector || vector instanceof ListVector) {
                variable = true;
                available -= Integer.BYTES; // terminal offset
                bits += 1 + Integer.SIZE;
            }
        }
        if (bits > 0) {
            // Without a previous sample, leave room for variable data.
            long fixed = !measured && variable ? available / 2 : available;
            rows = (int) Math.max(1L, Math.min(rows, fixed * Byte.SIZE / bits));
        }
        return Math.max(1L, available - (rows * bits + 7) / Byte.SIZE);
    }

    private int readBatch(VectorSchemaRoot root) throws SQLException, IOException {
        if (!result.next()) {
            done = true;
            return 0;
        }
        payload = 0;
        long budget = plan.batchBytes == 0 ? TARGET_BYTES : payloadBudget(root);
        ValueVectorUtility.preAllocate(root, rows);
        ColumnReader[] columns = new ColumnReader[bytesPerValue.length];
        long remainingBytes = budget;
        for (int i = 0; i < columns.length; ++i) {
            FieldVector vector = root.getVector(i);
            if (vector instanceof BaseVariableWidthVector) {
                // Share one speculative payload budget. An unknown
                // width gets a small starting allocation. If the budget is
                // spent, reserve the offsets and let the payload grow on use.
                long estimate = bytesPerValue[i] >= 0
                        ? (long) rows * bytesPerValue[i] : Math.min(65536L, rows * 16L);
                long size = Math.min(remainingBytes, estimate);
                remainingBytes -= size;
                ((BaseVariableWidthVector) vector).allocateNew(size, rows);
            } else if (vector instanceof ListVector && rows < INITIAL_ROWS) {
                // Arrow's default list reservations can dwarf a small byte
                // target. Start at one child per row and grow on demand.
                ((ListVector) vector).setInitialTotalCapacity(rows, rows);
            }
            columns[i] = new ColumnReader(vector, i + 1);
        }
        int count = 0;
        do {
            for (ColumnReader column : columns) {
                column.read(count);
            }
            ++count;
            // A small first batch can be followed by very large values.
            // End this window before advancing the cursor. Only next()
            // returning false means that the result set is exhausted.
            if (count == rows || (adaptive && payload >= budget)) {
                return count;
            }
        } while (result.next());
        done = true;
        return count;
    }

    /**
     * A short tail wastes reserved rows. Even a full batch can waste a large
     * payload reservation if long text or binary values give way to shorter
     * values or NULLs. Repack only sparse scalar vectors before export.
     */
    private void compactTableBuffers(VectorSchemaRoot root, boolean shortTail) {
        int count = root.getRowCount();
        for (FieldVector vector : root.getFieldVectors()) {
            if (vector instanceof BaseVariableWidthVector) {
                // Avoid creating the field buffer list for ordinary full vectors.
                if (!shortTail) {
                    ArrowBuf data = vector.getDataBuffer();
                    if (data.capacity() < MIN_COMPACT_BYTES
                            || data.readableBytes() > data.capacity() / 4) continue;
                }
            } else if (!shortTail || !(vector instanceof BaseFixedWidthVector)) {
                continue;
            }
            List<ArrowBuf> buffers = vector.getFieldBuffers();
            long used = 0;
            long capacity = 0;
            for (ArrowBuf buffer : buffers) {
                used += alignedLength(buffer);
                capacity += buffer.capacity();
            }
            if (capacity < MIN_COMPACT_BYTES || used > capacity / 4) continue;
            ArrowFieldNode node = new ArrowFieldNode(count, vector.getNullCount());
            try (ArrowBuf packed = plan.config.getAllocator().buffer(used)) {
                List<ArrowBuf> fields = new ArrayList<>(buffers.size());
                long offset = 0;
                for (ArrowBuf buffer : buffers) {
                    long size = buffer.readableBytes();
                    packed.setBytes(offset, buffer, buffer.readerIndex(), size);
                    fields.add(packed.slice(offset, size).writerIndex(size));
                    offset += alignedLength(buffer);
                }
                vector.loadFieldBuffers(node, fields);
            }
        }
    }

    private static long alignedLength(ArrowBuf buffer) {
        // Keep each of the compacted Arrow buffers 64-byte aligned.
        return (buffer.readableBytes() + 63) & ~63L;
    }

    private void resize(VectorSchemaRoot root, int count) {
        long bytes = 0;
        long limit = maxRows;
        for (int i = 0; i < bytesPerValue.length; ++i) {
            FieldVector vector = root.getVector(i);
            bytes += vector.getBufferSize();
            if (vector instanceof BaseVariableWidthVector) {
                long used = vector.getDataBuffer().writerIndex();
                bytesPerValue[i] = (int) ((used + count - 1) / count);
                // A long string column can dominate both the UTF-8 buffer
                // and the temporary Python strings created during conversion.
                // Estimate in encoded bytes so short text keeps its full window.
                if (vector.getMinorType() == MinorType.VARCHAR && bytesPerValue[i] > 0) {
                    limit = Math.min(limit, TEXT_COLUMN_BYTES / bytesPerValue[i]);
                }
            }
        }
        // An estimate, not a hard cap. A later row can always be larger.
        measured = true;
        long target = plan.batchBytes == 0 ? TARGET_BYTES : plan.batchBytes;
        long estimate = target * count / Math.max(1, bytes);
        rows = (int) Math.max(1L, Math.min(limit, estimate));
    }

    @Override
    public void close() {
        done = true;
    }
}
