package org.jaydebeapiarrow.extension.consumer;

import java.io.IOException;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;

import org.apache.arrow.adapter.jdbc.consumer.BaseConsumer;
import org.apache.arrow.adapter.jdbc.consumer.JdbcConsumer;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.ListVector;

/** Own the JDBC array while a single list is being populated. */
abstract class JdbcArrayConsumer extends BaseConsumer<ListVector> {
    JdbcArrayConsumer(ListVector list, int column) {
        super(list, column);
    }

    @Override
    public final void consume(ResultSet rows) throws SQLException, IOException {
        Array array = rows.getArray(columnIndexInResultSet);
        int row = currentIndex++;
        if (array == null) {
            vector.setNull(row);
            return;
        }
        // Array predates AutoCloseable. Preserve the primary conversion error
        // when a driver also fails to release the array locator.
        try (Release ignored = () -> release(array)) {
            int start = vector.startNewValue(row);
            int count = read(array, vector.getDataVector(), start);
            vector.endValue(row, count);
        }
    }

    abstract int read(Array array, FieldVector child, int start) throws SQLException, IOException;

    static boolean isTrino(Array array) {
        return "io.trino.jdbc.TrinoArray".equals(array.getClass().getName());
    }

    static JdbcArrayConsumer nested(ListVector vector, int column, JdbcConsumer<?> elements) {
        return new JdbcArrayConsumer(vector, column) {
            @Override
            int read(Array array, FieldVector child, int start) throws SQLException, IOException {
                if (child instanceof DateDayVector && isTrino(array)) {
                    // Trino exposes JDBC dates through getArray() only.
                    Object[] dates = (Object[]) array.getArray();
                    DateDayVector days = (DateDayVector) child;
                    for (int i = 0; i < dates.length; i++) {
                        if (dates[i] != null) {
                            long day = ((java.sql.Date) dates[i]).toLocalDate().toEpochDay();
                            days.setSafe(Math.addExact(start, i), Math.toIntExact(day));
                        }
                    }
                    return dates.length;
                }
                int index = start;
                try (ResultSet values = array.getResultSet()) {
                    while (values.next()) {
                        // Fixed-width getters can assume capacity. Variable-width
                        // consumers grow their own offsets and payload via setSafe.
                        if (child instanceof BaseFixedWidthVector && index >= child.getValueCapacity()) {
                            child.reAlloc();
                        }
                        elements.consume(values);
                        index = Math.incrementExact(index);
                    }
                }
                return index - start;
            }
        };
    }

    private interface Release extends AutoCloseable {
        @Override void close() throws SQLException;
    }

    private static void release(Array array) throws SQLException {
        try {
            array.free();
        } catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError ignored) {
            // Older drivers may not support freeing an Array explicitly.
        } catch (SQLException e) {
            if (e.getSQLState() == null || !e.getSQLState().startsWith("0A")) throw e;
        }
    }
}
