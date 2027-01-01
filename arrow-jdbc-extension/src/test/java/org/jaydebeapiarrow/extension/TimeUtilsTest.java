package org.jaydebeapiarrow.extension;

import org.junit.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Calendar;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class TimeUtilsTest {
    private static ResultSet rows(InvocationHandler handler) {
        return (ResultSet) Proxy.newProxyInstance(TimeUtilsTest.class.getClassLoader(),
                new Class<?>[] {ResultSet.class}, handler);
    }

    @Test
    public void legacyTimestampReusesOneUtcCalendarPerReader() throws SQLException {
        Calendar[] observed = new Calendar[3];
        int[] calls = new int[2];
        ResultSet rs = rows((proxy, method, args) -> {
            assertEquals(2, args[0]);
            if ("getObject".equals(method.getName())) {
                assertSame(LocalDateTime.class, args[1]);
                ++calls[0];
                throw new SQLException("JDBC 4.2 unsupported");
            }
            assertEquals("getTimestamp", method.getName());
            observed[calls[1]++] = (Calendar) args[1];
            return Timestamp.from(Instant.parse("1969-12-31T23:59:59.123456789Z"));
        });
        TimeUtils.TimestampReader reader = new TimeUtils.TimestampReader(null);
        assertEquals(-876544L, reader.read(rs, 2));
        assertEquals(-876544L, reader.read(rs, 2));
        new TimeUtils.TimestampReader(null).read(rs, 2);
        assertArrayEquals(new int[] {2, 3}, calls);
        assertEquals("UTC", observed[0].getTimeZone().getID());
        assertSame(observed[0], observed[1]);
        assertNotSame(observed[0], observed[2]);
    }

    @Test
    public void localAndZonedGettersKeepDistinctSemantics() throws SQLException {
        ResultSet rs = rows((proxy, method, args) -> {
            assertEquals("getObject", method.getName());
            if (args[1] == LocalDateTime.class) return LocalDateTime.parse("1970-01-01T01:00:00.123456");
            assertSame(OffsetDateTime.class, args[1]);
            return OffsetDateTime.parse("1970-01-01T01:00:00.123456+01:00");
        });
        Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        assertEquals(3_600_123_456L, new TimeUtils.TimestampReader(null).read(rs, 1));
        assertEquals(123456L, new TimeUtils.TimestampReader(utc).read(rs, 1));
        assertEquals(123456L, TimeUtils.parseTimestampAsMicroSeconds(rs, 1, utc, new AtomicBoolean()));
    }

    @Test
    public void timestampMicrosecondBoundaries() throws SQLException {
        Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        for (long limit : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
            Instant instant = Instant.ofEpochSecond(
                    Math.floorDiv(limit, 1_000_000L), Math.floorMod(limit, 1_000_000L) * 1000L);
            Instant outside = instant.plusNanos(limit < 0 ? -1000 : 1000);
            for (int mode = 0; mode < 3; mode++) {
                boolean legacy = mode == 2;
                AtomicBoolean fallback = new AtomicBoolean(legacy);
                Calendar calendar = mode == 1 ? utc : null;
                ResultSet rs = rows((proxy, method, args) -> {
                    Instant value = ((int) args[0] == 1) ? instant : outside;
                    if (legacy) {
                        assertEquals("getTimestamp", method.getName());
                        return Timestamp.from(value);
                    }
                    assertEquals("getObject", method.getName());
                    return args[1] == LocalDateTime.class
                            ? LocalDateTime.ofInstant(value, java.time.ZoneOffset.UTC)
                            : OffsetDateTime.ofInstant(value, java.time.ZoneOffset.UTC);
                });
                assertEquals(limit, TimeUtils.parseTimestampAsMicroSeconds(rs, 1, calendar, fallback));
                SQLException error = assertThrows(SQLException.class,
                        () -> TimeUtils.parseTimestampAsMicroSeconds(rs, 2, calendar, fallback));
                assertEquals("22008", error.getSQLState());
                assertEquals(legacy, fallback.get());
            }
        }
    }

    @Test
    public void onlyZeroNeedsWasNull() throws SQLException {
        int[] calls = {0};
        ResultSet rs = rows((proxy, method, args) -> {
            if ("wasNull".equals(method.getName())) return ++calls[0] == 3;
            assertEquals("getObject", method.getName());
            if (args[1] == LocalTime.class) return LocalTime.MIDNIGHT;
            if (args[1] == LocalDate.class) return LocalDate.ofEpochDay(0);
            return null;
        });
        assertTrue(TimeUtils.isPresent(rs, -1));
        assertTrue(TimeUtils.isPresent(rs, 1));
        assertEquals(0, calls[0]);
        assertTrue(TimeUtils.isPresent(rs, TimeUtils.parseTimeAsMilliSeconds(rs, 1, null, new AtomicBoolean())));
        assertTrue(TimeUtils.isPresent(rs, TimeUtils.parseDateAsMilliSeconds(rs, 1, null, new AtomicBoolean())));
        assertFalse(TimeUtils.isPresent(rs, new TimeUtils.TimestampReader(null).read(rs, 1)));
        assertEquals(3, calls[0]);
    }

    @Test
    public void db2NullAndOldDriverGettersCanFallBack() throws SQLException {
        for (Throwable failure : new Throwable[] {
                new NullPointerException(), new UnsupportedOperationException(), new AbstractMethodError()}) {
            ResultSet rs = rows((proxy, method, args) -> {
                switch (method.getName()) {
                    case "getObject": throw failure;
                    case "getDate":
                    case "getTime":
                    case "getTimestamp": return null;
                    case "wasNull": return true;
                    default: throw new AssertionError(method);
                }
            });
            assertFalse(TimeUtils.isPresent(rs, TimeUtils.parseDateAsMilliSeconds(rs, 1, null, new AtomicBoolean())));
            assertFalse(TimeUtils.isPresent(rs, TimeUtils.parseTimeAsMilliSeconds(rs, 1, null, new AtomicBoolean())));
            assertFalse(TimeUtils.isPresent(rs, new TimeUtils.TimestampReader(null).read(rs, 1)));
        }
    }

    @Test
    public void connectionFailuresAndCancelledReadsNeverRetry() {
        for (SQLException failure : new SQLException[] {
                new SQLException("connection", "08006"), new SQLException("cancelled", "57014"),
                new SQLException("cancelled", "HY008"), new SQLException("timeout", "HYT00"),
                new SQLTimeoutException("timeout")}) {
            ResultSet rs = rows((proxy, method, args) -> {
                assertEquals("getObject", method.getName());
                throw failure;
            });
            AtomicBoolean legacy = new AtomicBoolean();
            assertSame(failure, assertThrows(SQLException.class,
                    () -> TimeUtils.parseDateAsMilliSeconds(rs, 1, null, legacy)));
            assertSame(failure, assertThrows(SQLException.class,
                    () -> TimeUtils.parseTimeAsMilliSeconds(rs, 1, null, legacy)));
            assertSame(failure, assertThrows(SQLException.class,
                    () -> TimeUtils.parseTimestampAsMicroSeconds(rs, 1, null, legacy)));
            assertFalse(legacy.get());
        }
    }
}
