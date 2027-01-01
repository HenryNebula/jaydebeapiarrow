package org.jaydebeapiarrow.extension;

import org.apache.arrow.adapter.jdbc.JdbcToArrowUtils;

import java.sql.*;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Read timezone-aware timestamps as instants and naive timestamps as local date and time. */
public class TimeUtils {

    private static final Logger logger = Logger.getLogger(TimeUtils.class.getName());

    // A zero can mean midnight, the epoch, or SQL NULL.
    public static boolean isPresent(ResultSet rows, long ticks) throws SQLException {
        return ticks != 0 || !rows.wasNull();
    }

    private static void fallback(AtomicBoolean useLegacy, Throwable failure, String getter)
            throws SQLException {
        if (failure instanceof SQLException) {
            SQLException error = (SQLException) failure;
            String state = error.getSQLState();
            // Never retry a disconnected, cancelled or timed-out statement.
            if (error instanceof SQLTimeoutException || error instanceof SQLRecoverableException
                    || error instanceof SQLTransientConnectionException
                    || error instanceof SQLNonTransientConnectionException
                    || (state != null && state.startsWith("08"))
                    || "57014".equals(state) || "HY008".equals(state) || "70100".equals(state)
                    || "HYT00".equals(state) || "HYT01".equals(state) || "S1T00".equals(state)) {
                throw error;
            }
        }
        // Older drivers can throw a plain SQLException for JDBC 4.2 getters.
        // Db2 can throw a NullPointerException when a typed getter reads NULL.
        if (useLegacy.compareAndSet(false, true) && !(failure instanceof NullPointerException)) {
            logger.log(Level.FINE, "JDBC 4.2 temporal conversion unavailable. Using " + getter, failure);
        }
    }

    public static long parseDateAsMilliSeconds(ResultSet rows, int column, Calendar calendar,
                                               AtomicBoolean useLegacy) throws SQLException {
        if (!useLegacy.get()) {
            try {
                LocalDate date = rows.getObject(column, LocalDate.class);
                return date == null ? 0 : date.toEpochDay() * 86_400_000L;
            } catch (SQLException | UnsupportedOperationException | AbstractMethodError | NullPointerException e) {
                fallback(useLegacy, e, "getDate");
            }
        }
        Date date = rows.getDate(column, calendar != null ? calendar : JdbcToArrowUtils.getUtcCalendar());
        return date == null ? 0 : date.getTime();
    }

    public static int parseTimeAsMilliSeconds(ResultSet rows, int column, Calendar calendar,
                                              AtomicBoolean useLegacy) throws SQLException {
        if (!useLegacy.get()) {
            try {
                LocalTime time = rows.getObject(column, LocalTime.class);
                return time == null ? 0 : (int) (time.toNanoOfDay() / 1_000_000L);
            } catch (SQLException | UnsupportedOperationException | AbstractMethodError | NullPointerException e) {
                fallback(useLegacy, e, "getTime");
            }
        }
        Time time = rows.getTime(column);
        return time == null ? 0
                : time.toLocalTime().toSecondOfDay() * 1000 + (int) Math.floorMod(time.getTime(), 1000L);
    }

    /** A column owns its mutable JDBC calendar. Naive readers only need one for legacy drivers. */
    public static final class TimestampReader {
        private final boolean zoned;
        private final AtomicBoolean useLegacy;
        private Calendar calendar;

        public TimestampReader(Calendar calendar) {
            this(calendar, new AtomicBoolean());
        }

        private TimestampReader(Calendar calendar, AtomicBoolean useLegacy) {
            this.zoned = calendar != null;
            this.calendar = calendar;
            this.useLegacy = useLegacy;
        }

        public long read(ResultSet rows, int column) throws SQLException {
            if (useLegacy.get()) return readLegacy(rows, column);
            long seconds;
            int nanos;
            try {
                if (zoned) {
                    OffsetDateTime value = rows.getObject(column, OffsetDateTime.class);
                    if (value == null) return 0;
                    seconds = value.toEpochSecond();
                    nanos = value.getNano();
                } else {
                    LocalDateTime value = rows.getObject(column, LocalDateTime.class);
                    if (value == null) return 0;
                    seconds = value.toEpochSecond(ZoneOffset.UTC);
                    nanos = value.getNano();
                }
            } catch (SQLException | UnsupportedOperationException | AbstractMethodError | NullPointerException e) {
                fallback(useLegacy, e, "getTimestamp");
                return readLegacy(rows, column);
            }
            // An out-of-range value is a conversion error. Retrying a
            // legacy getter can silently wrap or reinterpret it.
            return toMicros(seconds, nanos);
        }

        private long readLegacy(ResultSet rows, int column) throws SQLException {
            if (calendar == null) calendar = JdbcToArrowUtils.getUtcCalendar();
            Timestamp value = rows.getTimestamp(column, calendar);
            return value == null ? 0
                    : toMicros(Math.floorDiv(value.getTime(), 1000L), value.getNanos());
        }

        private static long toMicros(long seconds, int nanos) throws SQLDataException {
            long fraction = nanos / 1000;
            // For the earliest representable instant, seconds * 1e6 alone
            // underflows. Move one whole second into the fractional term.
            if (seconds < 0) {
                seconds++;
                fraction -= 1_000_000L;
            }
            try {
                return Math.addExact(Math.multiplyExact(seconds, 1_000_000L), fraction);
            } catch (ArithmeticException overflow) {
                throw new SQLDataException("Timestamp outside Arrow microsecond range", "22008", overflow);
            }
        }
    }

    /** Compatibility entry point for callers that manage their own fallback flag. */
    public static long parseTimestampAsMicroSeconds(ResultSet rows, int column, Calendar calendar,
                                                   AtomicBoolean useLegacy) throws SQLException {
        return new TimestampReader(calendar, useLegacy).read(rows, column);
    }
}
