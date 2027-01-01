package org.jaydebeapiarrow.extension;

import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Random;

import static org.junit.Assert.assertEquals;

public class JdbcFormatTest {
    private static final long EPOCH_MICROS = 946684800000000L;

    @Test
    public void binaryTimestampReadsSignedBigEndianMicros() {
        ByteBuffer wire = ByteBuffer.allocate(Long.BYTES);
        long[] values = {Long.MIN_VALUE + 1, -EPOCH_MICROS - 1, -EPOCH_MICROS,
                -EPOCH_MICROS + 1, -1, 0, 1, 0x0102030480818283L, Long.MAX_VALUE - EPOCH_MICROS};
        for (long value : values) {
            assertEquals(value + EPOCH_MICROS,
                    JdbcFormat.PG_TIMESTAMP.timestamp(wire.putLong(0, value).array()));
        }

        Random random = new Random(79261);
        for (int i = 0; i < 10000; ++i) {
            long value = random.nextLong();
            long expected = value == Long.MIN_VALUE || value > Long.MAX_VALUE - EPOCH_MICROS
                    ? JdbcFormat.FALLBACK : value + EPOCH_MICROS;
            assertEquals(expected, JdbcFormat.PG_TIMESTAMP.timestamp(wire.putLong(0, value).array()));
        }
    }

    @Test
    public void binaryTimestampDelegatesSpecialCasesToJdbc() {
        ByteBuffer wire = ByteBuffer.allocate(Long.BYTES);
        for (long value : new long[] {Long.MIN_VALUE, Long.MAX_VALUE - EPOCH_MICROS + 1, Long.MAX_VALUE}) {
            assertEquals(JdbcFormat.FALLBACK,
                    JdbcFormat.PG_TIMESTAMP.timestamp(wire.putLong(0, value).array()));
        }
        for (int size : new int[] {0, 1, 7, 9, 16}) {
            assertEquals(JdbcFormat.FALLBACK, JdbcFormat.PG_TIMESTAMP.timestamp(new byte[size]));
        }
    }
}
