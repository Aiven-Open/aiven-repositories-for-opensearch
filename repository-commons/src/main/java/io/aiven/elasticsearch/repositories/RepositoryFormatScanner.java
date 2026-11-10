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

package io.aiven.elasticsearch.repositories;

import java.io.IOException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;

import org.opensearch.core.tasks.TaskCancelledException;

import io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider.StorageIO;

import static io.aiven.elasticsearch.repositories.RepositoryStorageIOProvider.REPOSITORY_METADATA_FILE_NAME;

/**
 * Counts the V1 and V2 blobs under a repository's base path. It reads the first
 * {@value AivenBlobContainerV2#HEADER_PREFIX_LENGTH} bytes of each blob and classifies it the way reads do, so it
 * needs no key. Leftovers that no snapshot references count too. With {@code shard_path_type} HASHED_PREFIX, shard
 * data lives outside the base path and isn't counted.
 */
public final class RepositoryFormatScanner {

    public static final int CONCURRENCY = 16;

    public record Result(boolean repositoryMetadataPresent, long v1Blobs, long v2Blobs) {

        public long blobsScanned() {
            return v1Blobs + v2Blobs;
        }
    }

    private final StorageIO storage;

    private final Executor executor;

    private final BooleanSupplier cancelled;

    private final Semaphore inFlight = new Semaphore(CONCURRENCY);

    private final AtomicReference<Exception> failure = new AtomicReference<>();

    private final LongAdder v1Blobs = new LongAdder();

    private final LongAdder v2Blobs = new LongAdder();

    private RepositoryFormatScanner(final StorageIO storage, final Executor executor, final BooleanSupplier cancelled) {
        this.storage = storage;
        this.executor = executor;
        this.cancelled = cancelled;
    }

    /**
     * @param storage   reads the stored bytes, without decryption
     * @param basePath  the repository base path, empty or ending with {@code /}
     * @param executor  runs the reads, at most {@value #CONCURRENCY} at a time
     * @param cancelled stops the scan with a {@link TaskCancelledException} once it returns true
     */
    public static Result scan(final StorageIO storage,
                              final String basePath,
                              final Executor executor,
                              final BooleanSupplier cancelled) throws IOException, InterruptedException {
        final var scanner = new RepositoryFormatScanner(storage, executor, cancelled);
        scanner.walk(basePath, basePath + REPOSITORY_METADATA_FILE_NAME);
        scanner.inFlight.acquire(CONCURRENCY);
        scanner.throwIfStopped();
        return new Result(storage.exists(basePath + REPOSITORY_METADATA_FILE_NAME), scanner.v1Blobs.sum(), scanner.v2Blobs.sum());
    }

    private void walk(final String path, final String repositoryMetadata) throws IOException, InterruptedException {
        for (final var blob : storage.listFiles(path, "").entrySet()) {
            final var blobPath = path + blob.getKey();
            if (!blobPath.equals(repositoryMetadata)) {
                submit(blobPath, blob.getValue());
            }
        }
        for (final var directory : storage.listDirectories(path)) {
            walk(path + directory + "/", repositoryMetadata);
        }
    }

    private void submit(final String blobPath, final long length) throws IOException, InterruptedException {
        throwIfStopped();
        inFlight.acquire();
        try {
            executor.execute(() -> {
                try {
                    (isFormatV2(blobPath, length) ? v2Blobs : v1Blobs).increment();
                } catch (final Exception e) {
                    failure.compareAndSet(null, e);
                } finally {
                    inFlight.release();
                }
            });
        } catch (final RuntimeException e) {
            inFlight.release();
            throw e;
        }
    }

    private boolean isFormatV2(final String blobPath, final long length) throws IOException {
        if (length < AivenBlobContainerV2.HEADER_PREFIX_LENGTH) {
            return false;
        }
        try (final var in = storage.read(blobPath, 0, AivenBlobContainerV2.HEADER_PREFIX_LENGTH)) {
            return AivenBlobContainerV2.isFormatV2(in.readNBytes(AivenBlobContainerV2.HEADER_PREFIX_LENGTH));
        }
    }

    private void throwIfStopped() throws IOException {
        if (cancelled.getAsBoolean()) {
            throw new TaskCancelledException("Encryption format scan cancelled");
        }
        final var e = failure.get();
        if (e != null) {
            throw new IOException("Encryption format scan failed", e);
        }
    }
}
