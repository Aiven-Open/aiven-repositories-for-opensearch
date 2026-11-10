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

import org.opensearch.action.ActionRunnable;
import org.opensearch.action.support.ActionFilters;
import org.opensearch.action.support.HandledTransportAction;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.action.ActionListener;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import io.aiven.elasticsearch.repositories.BlobStoreRepository;

/**
 * Scans on the node that receives the request. Every node registers every repository, so any node can read it.
 */
public final class TransportRepositoryFormatAction
        extends HandledTransportAction<RepositoryFormatAction.Request, RepositoryFormatAction.Response> {

    private final RepositoriesService repositoriesService;

    private final ThreadPool threadPool;

    @Inject
    public TransportRepositoryFormatAction(final TransportService transportService,
                                           final ActionFilters actionFilters,
                                           final RepositoriesService repositoriesService,
                                           final ThreadPool threadPool) {
        super(RepositoryFormatAction.NAME, transportService, actionFilters, RepositoryFormatAction.Request::new);
        this.repositoriesService = repositoriesService;
        this.threadPool = threadPool;
    }

    @Override
    protected void doExecute(final Task task,
                             final RepositoryFormatAction.Request request,
                             final ActionListener<RepositoryFormatAction.Response> listener) {
        final var executor = threadPool.generic();
        executor.execute(ActionRunnable.supply(listener, () -> {
            final var repository = repositoriesService.repository(request.repository());
            if (!(repository instanceof BlobStoreRepository<?, ?> aivenRepository)) {
                throw new IllegalArgumentException("Repository [" + request.repository() + "] is of type ["
                    + repository.getMetadata().type() + "], not [" + GcsRepositoryPlugin.REPOSITORY_TYPE + "]");
            }
            final var result = aivenRepository.scanEncryptionFormat(executor, ((CancellableTask) task)::isCancelled);
            return new RepositoryFormatAction.Response(request.repository(), result);
        }));
    }
}
