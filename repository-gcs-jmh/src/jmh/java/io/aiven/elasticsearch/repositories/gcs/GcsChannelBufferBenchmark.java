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

package io.aiven.elasticsearch.repositories.gcs;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;

/**
 * Ranged GCS reads through the SDK channel, with the read buffer capped at write_buffer_size, as GcsStorageIO did
 * before, or at 256 KiB, as it does now.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 5)
@Measurement(iterations = 5, time = 5)
public class GcsChannelBufferBenchmark {

    private static final int BLOB_LENGTH = 16 * 1024 * 1024;

    private static final int POSITION = 1024 * 1024;

    private static final int SMALL_BUFFER_SIZE = 256 * 1024;

    @Param({"64kb", "1mb", "2mb", "3mb", "8mb"})
    public String rangeSize;

    @Param("4m")
    public String g1RegionSize;

    private GcsBucket gcsBucket;

    private String trialPath;

    private BlobId blobId;

    private int length;

    private int maxAttempts;

    @Setup(Level.Trial)
    public void setUp(final BenchmarkParams params) throws IOException {
        BenchmarkEnvironment.setUpJvm(g1RegionSize);
        length = RepositoryState.parseSize(rangeSize);
        gcsBucket = GcsBucket.fromSystemProperties();
        gcsBucket.claimBasePath();
        trialPath = gcsBucket.newTrialPath();
        blobId = BlobId.of(gcsBucket.bucketName(), trialPath + "/blob");
        maxAttempts = gcsBucket.storage().getOptions().getRetrySettings().getMaxAttempts();

        final var content = new byte[BLOB_LENGTH];
        new Random(BLOB_LENGTH).nextBytes(content);
        gcsBucket.storage().create(BlobInfo.newBuilder(blobId).build(), content);
        final var expected = Arrays.copyOfRange(content, POSITION, POSITION + length);
        for (final int bufferSize : new int[] {rangeSizedBufferSize(), smallBufferSize()}) {
            try (var in = open(bufferSize)) {
                if (!Arrays.equals(expected, in.readAllBytes())) {
                    throw new IllegalStateException("Read returned different bytes than were written");
                }
            }
        }
        BenchmarkEnvironment.markTrial("start", params);
    }

    @TearDown(Level.Trial)
    public void tearDown(final BenchmarkParams params) throws IOException {
        BenchmarkEnvironment.markTrial("end", params);
        gcsBucket.deleteTrialPath(trialPath);
    }

    @Benchmark
    public long rangeSizedBuffer(final CallerBuffer buffer) throws IOException {
        try (var in = open(rangeSizedBufferSize())) {
            return buffer.readToEnd(in);
        }
    }

    @Benchmark
    public long smallBuffer(final CallerBuffer buffer) throws IOException {
        try (var in = open(smallBufferSize())) {
            return buffer.readToEnd(in);
        }
    }

    private int rangeSizedBufferSize() {
        return Math.min(length, gcsBucket.writeBufferSize());
    }

    private int smallBufferSize() {
        return Math.min(length, SMALL_BUFFER_SIZE);
    }

    private InputStream open(final int bufferSize) throws IOException {
        final var channel = gcsBucket.storage().reader(blobId);
        channel.seek(POSITION);
        channel.limit(POSITION + length);
        channel.setChunkSize(bufferSize);
        return Channels.newInputStream(new GcsRetryableReadChannel(channel, blobId, maxAttempts));
    }

    /**
     * The caller's read size: 8 KiB for stream copies, 1 MiB for format v2 frames.
     */
    @State(Scope.Thread)
    public static class CallerBuffer {

        @Param({"8kb", "1mb"})
        public String readSize;

        private byte[] bytes;

        @Setup(Level.Trial)
        public void setUp() {
            bytes = new byte[RepositoryState.parseSize(readSize)];
        }

        long readToEnd(final InputStream in) throws IOException {
            long total = 0;
            int read;
            while ((read = in.read(bytes)) != -1) {
                total += read;
            }
            return total;
        }
    }
}
