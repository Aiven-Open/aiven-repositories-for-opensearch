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
import java.util.Map;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionRequestValidationException;
import org.opensearch.action.ActionType;
import org.opensearch.action.ValidateActions;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.xcontent.ToXContentObject;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.tasks.CancellableTask;
import org.opensearch.tasks.Task;

import io.aiven.elasticsearch.repositories.RepositoryFormatScanner;

/**
 * Reports whether a repository holds V1 blobs, V2 blobs or both. The name keeps the action under the
 * {@code cluster:admin/repository/*} permissions that cover the other repository admin actions.
 */
public final class RepositoryFormatAction extends ActionType<RepositoryFormatAction.Response> {

    public static final String NAME = "cluster:admin/repository/aiven/encryption_format";

    public static final RepositoryFormatAction INSTANCE = new RepositoryFormatAction();

    private RepositoryFormatAction() {
        super(NAME, Response::new);
    }

    public static final class Request extends ActionRequest {

        private final String repository;

        public Request(final String repository) {
            this.repository = repository;
        }

        public Request(final StreamInput in) throws IOException {
            super(in);
            repository = in.readString();
        }

        @Override
        public void writeTo(final StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(repository);
        }

        @Override
        public ActionRequestValidationException validate() {
            return Strings.isNullOrEmpty(repository) ? ValidateActions.addValidationError("repository is missing", null) : null;
        }

        @Override
        public Task createTask(final long id,
                               final String type,
                               final String action,
                               final TaskId parentTaskId,
                               final Map<String, String> headers) {
            return new CancellableTask(id, type, action, getDescription(), parentTaskId, headers) {
                @Override
                public boolean shouldCancelChildrenOnCancellation() {
                    return false;
                }
            };
        }

        @Override
        public String getDescription() {
            return "repository[" + repository + "]";
        }

        String repository() {
            return repository;
        }
    }

    public static final class Response extends ActionResponse implements ToXContentObject {

        private final String repository;

        private final RepositoryFormatScanner.Result result;

        Response(final String repository, final RepositoryFormatScanner.Result result) {
            this.repository = repository;
            this.result = result;
        }

        Response(final StreamInput in) throws IOException {
            super(in);
            repository = in.readString();
            result = new RepositoryFormatScanner.Result(in.readBoolean(), in.readVLong(), in.readVLong());
        }

        @Override
        public void writeTo(final StreamOutput out) throws IOException {
            out.writeString(repository);
            out.writeBoolean(result.repositoryMetadataPresent());
            out.writeVLong(result.v1Blobs());
            out.writeVLong(result.v2Blobs());
        }

        @Override
        public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
            return builder.startObject()
                .field("repository", repository)
                .field("repository_metadata_present", result.repositoryMetadataPresent())
                .field("blobs_scanned", result.blobsScanned())
                .field("v1_blobs", result.v1Blobs())
                .field("v2_blobs", result.v2Blobs())
                .endObject();
        }

        RepositoryFormatScanner.Result result() {
            return result;
        }
    }
}
