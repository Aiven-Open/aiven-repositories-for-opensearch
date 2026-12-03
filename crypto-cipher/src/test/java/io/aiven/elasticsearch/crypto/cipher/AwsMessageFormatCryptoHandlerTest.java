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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import org.opensearch.common.io.InputStreamContainer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AwsMessageFormatCryptoHandlerTest extends CipherTestSupport {

    static final int F = 16;

    static final int FRAME_SIZE = F + MessageFormat.FRAME_OVERHEAD;

    @Test
    void headerLengthFollowsFromKeyProviderNameAndKeySize() {
        final var handler = handler(F);
        final var expected = 1 + 2 + 32 + 2 + 2
            + 2 + KEY_PROVIDER_NAME.length()
            + 2 + 64
            + 2 + 256
            + 1 + 4 + 32 + 16;

        assertEquals(expected, handler.initEncryptionMetadata().length());
        assertEquals(expected, handler.initEncryptionMetadata().length());
    }

    @Test
    void decryptedLengthInvertsEncryptedLength() throws IOException {
        final var handler = handler(F);
        for (int length = 0; length <= 3 * F + 1; length++) {
            final var header = handler.initEncryptionMetadata();
            final var encryptedLength = handler.estimateEncryptedLengthOfEntireContent(header, length);
            assertEquals(encryptedLength, encrypt(handler, header, randomBytes(length)).length);
            assertEquals(length, handler.estimateDecryptedLength(header, encryptedLength));
        }
    }

    @Test
    void loadsHeaderOfEmptyBlobShorterThanHeaderReadLength() throws IOException {
        final var handler = handler(F);
        final var ciphertext = encrypt(handler, new byte[0]);

        final var header = handler.loadEncryptionMetadata(headerSupplier(ciphertext));

        assertEquals(ciphertext.length - MessageFormat.FINAL_FRAME_OVERHEAD, header.length());
        assertEquals(0, handler.estimateDecryptedLength(header, ciphertext.length));
        assertEquals(0, decrypt(handler, ciphertext).length);
    }

    @Test
    void partSizeIsRoundedDownToWholeFrames() {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();

        assertEquals(5 * F, handler.adjustContentSizeForPartialEncryption(header, 5 * F + 3));
        assertEquals(5 * F, handler.adjustContentSizeForPartialEncryption(header, 5 * F));
        assertEquals(F, handler.adjustContentSizeForPartialEncryption(header, 3));
    }

    @ParameterizedTest
    @CsvSource({
        "1, 6, 83",
        "2, 3, 55",
        "7, 2, 202",
        "7, 2, 224"
    })
    void partsConcatenateToSingleStreamBytes(final int expectedParts,
                                             final int framesPerPart,
                                             final int length) throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var plaintext = randomBytes(length);
        final var partSize = framesPerPart * F;
        final var parts = Math.max(1, (length + partSize - 1) / partSize);
        assertEquals(expectedParts, parts);

        final var out = new ByteArrayOutputStream();
        for (int part = 0; part < parts; part++) {
            final var offset = part * partSize;
            final var partLength = Math.min(partSize, length - offset);
            final var container = handler.createEncryptingStreamOfPart(
                header,
                new InputStreamContainer(new ByteArrayInputStream(plaintext, offset, partLength), partLength, offset),
                parts,
                part);
            assertEquals(out.size(), container.getOffset(), "offset of part " + part);
            final var bytes = container.getInputStream().readAllBytes();
            assertEquals(container.getContentLength(), bytes.length, "length of part " + part);
            out.write(bytes);
        }

        assertArrayEquals(encrypt(handler, header, plaintext), out.toByteArray());
    }

    @Test
    void partThatEndsInsideFrameIsRefused() {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var plaintext = randomBytes(3 * F);

        assertThrows(IllegalArgumentException.class, () -> handler.createEncryptingStreamOfPart(
            header, new InputStreamContainer(new ByteArrayInputStream(plaintext, 0, F + 1), F + 1, 0), 2, 0));
        assertThrows(IllegalArgumentException.class, () -> handler.createEncryptingStreamOfPart(
            header, new InputStreamContainer(new ByteArrayInputStream(plaintext, 3, F), F, 3), 2, 1));
    }

    @Test
    void multipartChecksRangesEvenWhenPartsArriveOutOfOrder() throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var last = new InputStreamContainer(new ByteArrayInputStream(new byte[1]), 1, 2 * F);
        handler.createEncryptingStreamOfPart(header, last, 2, 1).getInputStream().readAllBytes();
        final var first = new InputStreamContainer(new ByteArrayInputStream(new byte[2 * F]), 2 * F, 0);
        assertThrows(IllegalArgumentException.class, () -> handler.createEncryptingStreamOfPart(header,
            new InputStreamContainer(first.getInputStream(), 3 * F, 0), 2, 0));
        assertThrows(IllegalArgumentException.class, () -> handler.createEncryptingStreamOfPart(header, first, 3, 0));
        handler.createEncryptingStreamOfPart(header, first, 2, 0).getInputStream().readAllBytes();
    }

    @ParameterizedTest
    @CsvSource({"-16,16,2,1", "0,-1,1,0", "16,16,1,0", "0,16,0,0", "0,16,1,-1", "0,16,1,1",
        "68719476720,1,2,1", "0,9223372036854775807,1,0"})
    void invalidPartIsRefusedBeforeEncryption(final long offset, final long length, final int count, final int index) {
        final var handler = handler(F);
        final var source = new InputStreamContainer(new ByteArrayInputStream(new byte[0]), length, offset);
        assertThrows(IllegalArgumentException.class,
            () -> handler.createEncryptingStreamOfPart(handler.initEncryptionMetadata(), source, count, index));
    }

    @ParameterizedTest
    @ValueSource(ints = {F - 1, F + 1, 2 * F})
    void multipartRejectsSourceWhoseLengthChanged(final int actualLength) throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var part = new InputStreamContainer(new ByteArrayInputStream(randomBytes(actualLength)), F, 0);
        try (final var in = handler.createEncryptingStreamOfPart(header, part, 2, 0).getInputStream()) {
            assertArrayEquals(header.toByteArray(), in.readNBytes(header.length()));
            assertThrows(IOException.class, in::read);
            assertThrows(IOException.class, in::read);
        }
    }

    @Test
    void recreatedPartOnlyReplaysIdenticalFrames() throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var data = randomBytes(F);
        final var original = new InputStreamContainer(new ByteArrayInputStream(data), F, F);
        final var expected = handler.createEncryptingStreamOfPart(header, original, 2, 1).getInputStream().readAllBytes();
        final var retry = new InputStreamContainer(new ByteArrayInputStream(data), F, F);
        assertArrayEquals(expected, handler.createEncryptingStreamOfPart(header, retry, 2, 1).getInputStream().readAllBytes());
        data[0] ^= 1;
        final var changed = new InputStreamContainer(new ByteArrayInputStream(data), F, F);
        assertThrows(IOException.class, () -> handler.createEncryptingStreamOfPart(header, changed, 2, 1).getInputStream().read());
    }

    @Test
    void resetRejectsChangedSourceBeforeReturningChangedFrame() throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var data = randomBytes(F + 1);
        final var stream = new InputStreamContainer(new ByteArrayInputStream(data), data.length, 0);
        try (final var in = handler.createEncryptingStream(header, stream).getInputStream()) {
            in.mark(Integer.MAX_VALUE);
            in.readAllBytes();
            in.reset();
            data[F] ^= 1;
            assertEquals(header.length() + FRAME_SIZE, in.readNBytes(header.length() + FRAME_SIZE).length);
            assertThrows(IOException.class, in::read);
        }
    }

    @Test
    void parsedHeaderCannotBeUsedToStartAnotherWrite() throws IOException {
        final var handler = handler(F);
        final var ciphertext = encrypt(handler, randomBytes(F));
        final var parsed = handler.loadEncryptionMetadata(headerSupplier(ciphertext));
        final var source = new InputStreamContainer(new ByteArrayInputStream(new byte[0]), 0, 0);
        assertThrows(IllegalStateException.class, () -> handler.createEncryptingStream(parsed, source));
        assertThrows(IllegalStateException.class, () -> handler.createEncryptingStreamOfPart(parsed, source, 1, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = {3 * F + 7, 3 * F})
    void readsEveryRangeOfThreeFrameBlob(final int length) throws IOException {
        final var handler = handler(F);
        final var plaintext = randomBytes(length);
        final var ciphertext = encrypt(handler, plaintext);
        final var header = handler.loadEncryptionMetadata(headerSupplier(ciphertext));

        for (int start = 0; start < length; start++) {
            for (int end = start; end < length; end++) {
                final var provider = handler.createDecryptingStreamOfRange(header, start, end);
                final var range = provider.getAdjustedRange();
                try (final var in = provider.getDecryptedStreamProvider()
                    .apply(new ByteArrayInputStream(slice(ciphertext, range[0], range[1])))) {
                    assertArrayEquals(Arrays.copyOfRange(plaintext, start, end + 1), in.readAllBytes(),
                        "range [" + start + ", " + end + "]");
                }
            }
        }
    }

    @Test
    void adjustedRangeCoversWholeFrames() {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var headerLength = header.length();

        final var range = handler.createDecryptingStreamOfRange(header, F + 1, 2 * F + 3).getAdjustedRange();

        assertEquals(headerLength + FRAME_SIZE, range[0]);
        assertEquals(headerLength + 3 * FRAME_SIZE + 8 - 1, range[1]);
    }

    @Test
    void flippedMessageIdIsRefused() throws IOException {
        assertTamperedBlobIsRefused((ciphertext, headerLength) -> ciphertext[1 + 2 + 5] ^= 1, "commitment");
    }

    @Test
    void flippedCommitmentIsRefused() throws IOException {
        assertTamperedBlobIsRefused(
            (ciphertext, headerLength) -> ciphertext[headerLength - MessageFormat.TAG_LENGTH - 1] ^= 1, "commitment");
    }

    @Test
    void flippedFrameLengthIsRefused() throws IOException {
        assertTamperedBlobIsRefused(
            (ciphertext, headerLength) -> ciphertext[headerLength - MessageFormat.TAG_LENGTH - 32 - 1] ^= 2,
            "authentication");
    }

    @Test
    void flippedHeaderTagIsRefused() throws IOException {
        assertTamperedBlobIsRefused((ciphertext, headerLength) -> ciphertext[headerLength - 1] ^= 1, "authentication");
    }

    @Test
    void outOfOrderFramesAreRefused() throws IOException {
        assertTamperedBlobIsRefused((ciphertext, headerLength) -> {
            final var first = Arrays.copyOfRange(ciphertext, headerLength, headerLength + FRAME_SIZE);
            System.arraycopy(ciphertext, headerLength + FRAME_SIZE, ciphertext, headerLength, FRAME_SIZE);
            System.arraycopy(first, 0, ciphertext, headerLength + FRAME_SIZE, FRAME_SIZE);
        }, "Expected frame 1, found frame 2");
    }

    @Test
    void flippedFrameCiphertextIsRefused() throws IOException {
        assertTamperedBlobIsRefused(
            (ciphertext, headerLength) -> ciphertext[headerLength + 4 + MessageFormat.IV_LENGTH + 3] ^= 1,
            "Frame 1 failed authentication");
    }

    @Test
    void flippedFinalFrameContentLengthIsRefused() throws IOException {
        assertTamperedBlobIsRefused(
            (ciphertext, headerLength) -> ciphertext[headerLength + 3 * FRAME_SIZE + 4 + 4 + MessageFormat.IV_LENGTH + 3] ^= 1,
            "Frame 4");
    }

    @Test
    void missingFinalFrameIsRefused() throws IOException {
        final var handler = handler(F);
        final var ciphertext = encrypt(handler, randomBytes(3 * F + 7));
        final var headerLength = handler.loadEncryptionMetadata(headerSupplier(ciphertext)).length();

        assertThrows(IOException.class, () -> decrypt(handler, Arrays.copyOf(ciphertext, headerLength + 3 * FRAME_SIZE)));
    }

    @ParameterizedTest
    @ValueSource(ints = {3 * F + 7, 3 * F, 0})
    void bytesAfterFinalFrameAreRefused(final int length) throws IOException {
        final var handler = handler(F);
        final var ciphertext = encrypt(handler, randomBytes(length));

        final var e = assertThrows(IOException.class, () -> decrypt(handler, Arrays.copyOf(ciphertext, ciphertext.length + 1)));
        assertTrue(e.getMessage().contains("Unexpected bytes after final frame"), e.getMessage());
    }

    @Test
    void blobForAnotherKeyPairIsRefused() throws IOException {
        final var ciphertext = encrypt(handler(otherKeyPair, F), randomBytes(10));

        final var e = assertThrows(IOException.class, () -> decrypt(handler(F), ciphertext));
        assertTrue(e.getMessage().contains("data key"), e.getMessage());
    }

    @Test
    void resetAtStartWritesSameBytesAgain() throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var plaintext = randomBytes(3 * F + 7);
        final var expected = encrypt(handler, header, plaintext);

        final var in = handler.createEncryptingStream(
            header, new InputStreamContainer(new ByteArrayInputStream(plaintext), plaintext.length, 0)).getInputStream();
        assertTrue(in.markSupported());
        in.mark(Integer.MAX_VALUE);
        in.readNBytes(expected.length / 2);
        in.reset();
        in.readNBytes(expected.length - 1);
        in.reset();

        assertArrayEquals(expected, in.readAllBytes());
    }

    @Test
    void resetAfterSingleFrameWritesSameBytesAgain() throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var plaintext = randomBytes(F / 2);
        final var expected = encrypt(handler, header, plaintext);

        final var in = handler.createEncryptingStream(
            header, new InputStreamContainer(new ByteArrayInputStream(plaintext), plaintext.length, 0)).getInputStream();
        in.mark(Integer.MAX_VALUE);
        assertArrayEquals(expected, in.readAllBytes());
        in.reset();

        assertArrayEquals(expected, in.readAllBytes());
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, F / 2, F, F + 1, 3 * F + 5, 10 * F})
    void encryptsWholeSourceWhateverContentLengthSays(final long contentLength) throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var plaintext = randomBytes(3 * F + 5);

        final var ciphertext = handler.createEncryptingStream(
            header, new InputStreamContainer(new ByteArrayInputStream(plaintext), contentLength, 0))
            .getInputStream().readAllBytes();

        assertArrayEquals(encrypt(handler, header, plaintext), ciphertext);
    }

    @Test
    void singleByteReadsWriteSameBytes() throws IOException {
        final var handler = handler(F);
        final var header = handler.initEncryptionMetadata();
        final var plaintext = randomBytes(3 * F + 5);
        final var expected = encrypt(handler, header, plaintext);

        final var in = handler.createEncryptingStream(
            header, new InputStreamContainer(new ByteArrayInputStream(plaintext), plaintext.length, 0)).getInputStream();
        final var actual = new ByteArrayOutputStream();
        for (var b = in.read(); b != -1; b = in.read()) {
            actual.write(b);
        }

        assertArrayEquals(expected, actual.toByteArray());
    }

    @Test
    void encryptsWholeSourceThatEndsStreamOnZeroLengthRead() throws IOException {
        final var frameLength = 64 * 1024;
        final var handler = handler(frameLength);
        final var plaintext = randomBytes(2 * frameLength + 7);
        final var source = new ByteArrayInputStream(plaintext) {
            @Override
            public synchronized int read(final byte[] b, final int off, final int len) {
                return len == 0 ? -1 : super.read(b, off, len);
            }
        };

        final var ciphertext = handler.createEncryptingStream(
            handler.initEncryptionMetadata(),
            new InputStreamContainer(source, plaintext.length, 0)).getInputStream().readAllBytes();

        assertArrayEquals(plaintext, decrypt(handler, ciphertext));
    }

    @Test
    void resetAfterMarkInsideStreamIsRefused() throws IOException {
        final var handler = handler(F);
        final var plaintext = randomBytes(3 * F);
        final var in = handler.createEncryptingStream(
            handler.initEncryptionMetadata(),
            new InputStreamContainer(new ByteArrayInputStream(plaintext), plaintext.length, 0)).getInputStream();

        in.read();
        in.mark(Integer.MAX_VALUE);

        assertThrows(IOException.class, in::reset);
    }

    @Test
    void closeRemovesHandlerFromRegistryOnceAndKeepsItUsable() throws IOException {
        final var plugin = new AwsMessageFormatCryptoPlugin();
        final var registryRemovals = new AtomicInteger();
        final var handler = (AwsMessageFormatCryptoHandler) plugin.getOrCreateCryptoHandler(
            keyProvider(), KEY_PROVIDER_NAME, "aiven-rsa", registryRemovals::incrementAndGet);

        handler.close();
        handler.close();

        assertEquals(1, registryRemovals.get());
        final var plaintext = randomBytes(100);
        assertArrayEquals(plaintext, decrypt(handler, encrypt(handler, plaintext)));
        assertNotSame(handler, plugin.getOrCreateCryptoHandler(keyProvider(), KEY_PROVIDER_NAME, "aiven-rsa", () -> { }));
    }

    @FunctionalInterface
    interface Tampering {
        void apply(byte[] ciphertext, int headerLength);
    }

    private static void assertTamperedBlobIsRefused(final Tampering tampering, final String message) throws IOException {
        final var handler = handler(F);
        final var ciphertext = encrypt(handler, randomBytes(3 * F + 7));
        final var headerLength = handler.loadEncryptionMetadata(headerSupplier(ciphertext)).length();
        tampering.apply(ciphertext, headerLength);

        final var e = assertThrows(IOException.class, () -> decrypt(handler, ciphertext));
        assertTrue(e.getMessage().contains(message), e.getMessage());
    }
}
