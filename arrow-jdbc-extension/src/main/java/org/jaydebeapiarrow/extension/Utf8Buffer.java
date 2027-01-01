package org.jaydebeapiarrow.extension;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/** Allocate lazily, once per JDBC iterator. Copy output to Arrow before reuse. */
final class Utf8Buffer {
    static final int MAX_UNITS = 4096;
    private final CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder()
            .onMalformedInput(CodingErrorAction.REPLACE)
            .onUnmappableCharacter(CodingErrorAction.REPLACE);
    private final CharBuffer chars = CharBuffer.allocate(MAX_UNITS);
    // A UTF-16 unit needs at most three bytes, a surrogate pair needs four.
    private final ByteBuffer output = ByteBuffer.allocate(3 * MAX_UNITS);
    final byte[] bytes = output.array();

    static boolean use(String value) {
        int n = value.length();
        // A performance hint only. Both paths encode every character as UTF-8.
        return n >= 1024 && n <= MAX_UNITS &&
                (value.charAt(0) | value.charAt(n >>> 1) | value.charAt(n - 1)) < 128;
    }

    int encode(String value) {
        int size = value.length();
        if (size > MAX_UNITS) return -1;
        value.getChars(0, size, chars.array(), 0);
        chars.clear();
        chars.limit(size);
        output.clear();
        return encoder.reset().encode(chars, output, true).isUnderflow() ? output.position() : -1;
    }
}
