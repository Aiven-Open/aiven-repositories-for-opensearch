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
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessageAllocationLimitsTest extends CipherTestSupport {

    @ParameterizedTest
    @ValueSource(ints = {1, 4096, MessageFormat.FRAME_LENGTH, MessageHeader.MAX_FRAME_LENGTH})
    void readsSdkFramesOnWholeAndRangedPaths(final int frameLength) throws IOException {
        final var handler = handler(MessageFormat.FRAME_LENGTH);
        final var plaintext = randomBytes(9);
        final var blob = awsCrypto(frameLength).encryptData(jceMasterKey(), plaintext).getResult();
        assertArrayEquals(plaintext, decrypt(handler, blob));

        final var header = handler.loadEncryptionMetadata(headerSupplier(blob));
        assertEquals(frameLength, header.frameLength());
        final var provider = handler.createDecryptingStreamOfRange(header, 1, 6);
        final var range = provider.getAdjustedRange();
        final var encryptedRange = new ByteArrayInputStream(slice(blob, range[0], range[1]));
        try (final var in = provider.getDecryptedStreamProvider().apply(encryptedRange)) {
            assertArrayEquals(Arrays.copyOfRange(plaintext, 1, 7), in.readAllBytes());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, MessageHeader.MAX_FRAME_LENGTH + 1, Integer.MAX_VALUE})
    void rejectsUnsupportedFrameLengthBeforeReadingFrames(final int frameLength) {
        final var handler = handler(MessageFormat.FRAME_LENGTH);
        final var bytes = handler.initEncryptionMetadata().toByteArray();
        final var offset = bytes.length - MessageFormat.TAG_LENGTH - MessageFormat.COMMITMENT_LENGTH - 4;
        ByteBuffer.wrap(bytes).putInt(offset, frameLength);
        assertBothReadsReject(handler, bytes, "Invalid frame length");
        assertThrows(IllegalArgumentException.class, () -> handler(frameLength).initEncryptionMetadata());
    }

    @Test
    void finalFrameCannotExceedTheAuthenticatedFrameLength() throws IOException {
        final var handler = handler(SMALL_FRAME_LENGTH);
        final var blob = encrypt(handler, randomBytes(9));
        final var header = handler.loadEncryptionMetadata(headerSupplier(blob));
        ByteBuffer.wrap(blob).putInt(header.length() + 4 + 4 + MessageFormat.IV_LENGTH, Integer.MAX_VALUE);
        final var whole = assertThrows(IOException.class, () -> decrypt(handler, blob));
        assertTrue(whole.getMessage().contains("invalid content length"), whole.getMessage());

        final var provider = handler.createDecryptingStreamOfRange(header, 0, 0);
        final var range = provider.getAdjustedRange();
        final var encryptedRange = new ByteArrayInputStream(slice(blob, range[0], range[1]));
        try (final var in = provider.getDecryptedStreamProvider().apply(encryptedRange)) {
            final var ranged = assertThrows(IOException.class, in::read);
            assertEquals(whole.getMessage(), ranged.getMessage());
        }
    }

    @Test
    void headerLimitIncludesAllFieldsAndTheTag() throws IOException {
        final var max = AwsMessageFormatCryptoHandler.HEADER_READ_LENGTH;
        final var padding = max - handler(SMALL_FRAME_LENGTH).initEncryptionMetadata().length();
        final var providerName = KEY_PROVIDER_NAME + "x".repeat(padding);
        final var handler = namedHandler(providerName);
        final var plaintext = randomBytes(9);
        final var blob = encrypt(handler, plaintext);
        assertArrayEquals(plaintext, decrypt(handler, blob));
        assertEquals(max, handler.loadEncryptionMetadata(headerSupplier(blob)).length());
        assertThrows(IllegalArgumentException.class, () -> namedHandler(providerName + "x").initEncryptionMetadata());

        final var fields = ByteBuffer.wrap(blob);
        fields.position(1 + 2 + MessageFormat.MESSAGE_ID_LENGTH + 2 + 2);
        for (int i = 0; i < 2; i++) {
            final var length = Short.toUnsignedInt(fields.getShort());
            fields.position(fields.position() + length);
        }
        final var wrappedKeyLength = fields.getShort(fields.position());
        fields.putShort((short) (wrappedKeyLength + 1));
        assertBothReadsReject(handler, Arrays.copyOf(blob, fields.position()), "Message header is longer");
    }

    private static AwsMessageFormatCryptoHandler namedHandler(final String name) {
        return new AwsMessageFormatCryptoHandler(AwsMessageFormatCryptoPlugin.materialsManager(keyProvider(), name),
            SMALL_FRAME_LENGTH, () -> { });
    }

    private static void assertBothReadsReject(final AwsMessageFormatCryptoHandler handler,
                                              final byte[] blob,
                                              final String expected) {
        final var whole = assertThrows(IOException.class, () -> decrypt(handler, blob));
        assertTrue(whole.getMessage().contains(expected), whole.getMessage());
        final var ranged = assertThrows(IOException.class, () -> handler.loadEncryptionMetadata(headerSupplier(blob)));
        assertTrue(ranged.getMessage().contains(expected), ranged.getMessage());
    }
}
