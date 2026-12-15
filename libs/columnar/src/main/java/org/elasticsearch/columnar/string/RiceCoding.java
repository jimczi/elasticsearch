/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.RandomAccessInput;

import java.io.IOException;

/**
 * Rice codes: a value {@code v} with parameter {@code k} is {@code v >>> k} in unary (ones ended by a zero), then the low
 * {@code k} bits. A quotient of {@link #ESCAPE} or more is written as {@link #ESCAPE} ones and the value in
 * {@link #RAW_BITS} bits. Bits are little-endian; a reader may read up to seven bytes past the last one written.
 */
final class RiceCoding {

    static final int ESCAPE = 40;
    static final int RAW_BITS = 56;

    private RiceCoding() {}

    /** The parameter for values of this mean: about the bits of the mean. */
    static int parameter(long sum, long count) {
        if (count == 0 || sum < count) {
            return 0;
        }
        return Math.min(RAW_BITS - 1, 63 - Long.numberOfLeadingZeros(sum / count));
    }

    /** Bits {@code value} takes at {@code k}. */
    static long bits(long value, int k) {
        final long quotient = value >>> k;
        return quotient >= ESCAPE ? ESCAPE + RAW_BITS : quotient + 1 + k;
    }

    static final class Writer {
        private final DataOutput out;
        private long buffer;
        private int buffered;

        Writer(DataOutput out) {
            this.out = out;
        }

        void write(long value, int k) throws IOException {
            final long quotient = value >>> k;
            if (quotient >= ESCAPE) {
                ones(ESCAPE);
                bits(value, RAW_BITS);
                return;
            }
            final int q = (int) quotient;
            if (q + 1 + k <= 64) {
                // The ones, the zero ending them and the low bits, in one write.
                bits(((1L << q) - 1) | ((value & ((1L << k) - 1)) << (q + 1)), q + 1 + k);
                return;
            }
            ones(q);
            bits(0, 1);
            bits(value & ((1L << k) - 1), k);
        }

        private void ones(int count) throws IOException {
            while (count > 0) {
                final int n = Math.min(count, 32);
                bits((1L << n) - 1, n);
                count -= n;
            }
        }

        /** Writes the low {@code n} bits of {@code value}, {@code n} at most 64. */
        void bits(long value, int n) throws IOException {
            if (n == 0) {
                return;
            }
            if (n < 64) {
                value &= (1L << n) - 1;
            }
            buffer |= value << buffered;
            if (buffered + n >= 64) {
                out.writeLong(buffer);
                final int written = 64 - buffered;
                buffer = written == 64 ? 0 : value >>> written;
                buffered = n - written;
            } else {
                buffered += n;
            }
        }

        /** Writes the bits still buffered, in whole bytes. */
        void finish() throws IOException {
            while (buffered > 0) {
                out.writeByte((byte) buffer);
                buffer >>>= 8;
                buffered -= 8;
            }
            buffer = 0;
            buffered = 0;
        }
    }

    static final class Reader {
        private final RandomAccessInput in;
        private long position;

        Reader(RandomAccessInput in, long byteOffset) {
            this.in = in;
            this.position = byteOffset << 3;
        }

        long read(int k) throws IOException {
            int quotient = 0;
            while (true) {
                final long word = in.readLong(position >>> 3) >>> (position & 7);
                final int run = Long.numberOfTrailingZeros(~word);
                if (run >= 56) {
                    // Only the first 57 bits of the word are certain; count them and look again.
                    quotient += 56;
                    position += 56;
                    if (quotient >= ESCAPE) {
                        return escaped(quotient);
                    }
                    continue;
                }
                quotient += run;
                if (quotient >= ESCAPE) {
                    position += run;
                    return escaped(quotient);
                }
                position += run + 1;
                break;
            }
            return ((long) quotient << k) | bits(k);
        }

        private long escaped(int quotient) throws IOException {
            // Exactly ESCAPE ones were written; give back any counted past them.
            position -= quotient - ESCAPE;
            return bits(RAW_BITS);
        }

        /** Reads {@code n} bits, {@code n} at most 57. */
        long bits(int n) throws IOException {
            if (n == 0) {
                return 0;
            }
            final long word = in.readLong(position >>> 3) >>> (position & 7);
            position += n;
            return n == 64 ? word : word & ((1L << n) - 1);
        }
    }
}
