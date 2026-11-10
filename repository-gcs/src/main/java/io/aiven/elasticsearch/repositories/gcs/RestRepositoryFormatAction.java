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

import java.util.List;

import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.RestRequest;
import org.opensearch.rest.action.RestCancellableNodeClient;
import org.opensearch.rest.action.RestToXContentListener;
import org.opensearch.transport.client.node.NodeClient;

import static org.opensearch.rest.RestRequest.Method.GET;

/**
 * {@code GET _plugins/_aiven/repository/{repository}/encryption_format}. Closing the connection cancels the scan.
 */
public final class RestRepositoryFormatAction extends BaseRestHandler {

    @Override
    public String getName() {
        return "aiven_repository_encryption_format";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(GET, "/_plugins/_aiven/repository/{repository}/encryption_format"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(final RestRequest request, final NodeClient client) {
        final var formatRequest = new RepositoryFormatAction.Request(request.param("repository"));
        return channel -> new RestCancellableNodeClient(client, request.getHttpChannel())
            .execute(RepositoryFormatAction.INSTANCE, formatRequest, new RestToXContentListener<>(channel));
    }
}
