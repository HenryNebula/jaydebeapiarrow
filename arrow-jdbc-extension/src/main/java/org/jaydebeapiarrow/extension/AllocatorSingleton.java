package org.jaydebeapiarrow.extension;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.arrow.memory.AllocationListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.memory.rounding.DefaultRoundingPolicy;
import org.apache.arrow.memory.rounding.SegmentRoundingPolicy;

public enum AllocatorSingleton {
    INSTANCE;

    // Arrow packs validity bits with the data (or offsets). With power-of-two
    // row counts those few extra bytes can nearly double the allocation.
    // Round large vectors in small segments and keep tiny C Data structs small.
    private static final int SEGMENT_BYTES = 1024;
    private static final SegmentRoundingPolicy segments = new SegmentRoundingPolicy(SEGMENT_BYTES);
    private static final RootAllocator rootAllocator = new RootAllocator(
            AllocationListener.NOOP, Long.MAX_VALUE, size -> size <= SEGMENT_BYTES
                    ? DefaultRoundingPolicy.DEFAULT_ROUNDING_POLICY.getRoundedSize(size)
                    : segments.getRoundedSize(size));
    private static final AtomicInteger childNumber = new AtomicInteger(0);
    // Vectors and C Data exports can outlive their originating iterator.
    // The last owner of each buffer releases its allocation independently.
    private static final BufferAllocator exportAllocator =
            rootAllocator.newChildAllocator("c-data-export", 0, Long.MAX_VALUE);

    public static BufferAllocator getChildAllocator() {
        return rootAllocator.newChildAllocator(nextChildName(), 0, Long.MAX_VALUE);
    }

    public static BufferAllocator getExportAllocator() {
        return exportAllocator;
    }

    private static String nextChildName() {
        return "Allocator-Child-" + childNumber.incrementAndGet();
    }

}
