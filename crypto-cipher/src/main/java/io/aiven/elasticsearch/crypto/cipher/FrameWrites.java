/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.elasticsearch.crypto.cipher;

import java.io.IOException;
import java.security.MessageDigest;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/** Shared by all streams and retries for one message, never by different messages. */
final class FrameWrites {
    private record Part(long start, long end) {
    }

    private final TreeMap<Integer, Part> parts = new TreeMap<>();
    private int partCount;

    private final ConcurrentHashMap<Long, byte[]> tags = new ConcurrentHashMap<>();

    synchronized void reservePart(final int count, final int index, final long start, final long end) {
        if (partCount != 0 && partCount != count) {
            throw new IllegalArgumentException("Part count changed within a message");
        }
        final var part = new Part(start, end);
        final var previous = parts.lowerEntry(index);
        final var next = parts.higherEntry(index);
        if (previous != null && !ordered(previous.getKey(), previous.getValue(), index, part)
            || next != null && !ordered(index, part, next.getKey(), next.getValue())) {
            throw new IllegalArgumentException("Inconsistent range for part " + index);
        }
        final var existing = parts.putIfAbsent(index, part);
        if (existing != null && !existing.equals(part)) {
            throw new IllegalArgumentException("Range changed for part " + index);
        }
        partCount = count;
    }

    private static boolean ordered(final int leftIndex, final Part left, final int rightIndex, final Part right) {
        return leftIndex + 1 == rightIndex ? left.end() == right.start() : left.end() < right.start();
    }

    /** Must run before a frame is emitted: a different tag under the same nonce means different ciphertext. */
    void verifyFrame(final long sequenceNumber, final byte[] tag) throws IOException {
        final var previous = tags.putIfAbsent(sequenceNumber, tag);
        if (previous != null && !MessageDigest.isEqual(previous, tag)) {
            throw new IOException("Retry changed the plaintext of frame " + sequenceNumber);
        }
    }
}
