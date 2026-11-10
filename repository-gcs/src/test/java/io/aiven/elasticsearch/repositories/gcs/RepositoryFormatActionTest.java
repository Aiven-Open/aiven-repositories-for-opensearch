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

import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.Strings;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.tasks.CancellableTask;

import io.aiven.elasticsearch.repositories.RepositoryFormatScanner;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class RepositoryFormatActionTest {

    @Test
    void responseSurvivesTransportAndRendersFormat() throws IOException {
        final var response = new RepositoryFormatAction.Response("repo", new RepositoryFormatScanner.Result(true, 2, 3));
        final var out = new BytesStreamOutput();
        response.writeTo(out);

        final var copy = new RepositoryFormatAction.Response(out.bytes().streamInput());

        assertEquals(response.result(), copy.result());
        assertEquals("{\"repository\":\"repo\",\"repository_metadata_present\":true,\"blobs_scanned\":5,"
            + "\"v1_blobs\":2,\"v2_blobs\":3}", Strings.toString(MediaTypeRegistry.JSON, copy));
    }

    @Test
    void requestNeedsRepositoryAndRunsAsCancellableTask() throws IOException {
        assertNotNull(new RepositoryFormatAction.Request("").validate());
        final var request = new RepositoryFormatAction.Request("repo");
        assertNull(request.validate());
        final var out = new BytesStreamOutput();
        request.writeTo(out);
        assertEquals("repo", new RepositoryFormatAction.Request(out.bytes().streamInput()).repository());

        assertInstanceOf(CancellableTask.class,
            request.createTask(1, "transport", RepositoryFormatAction.NAME, TaskId.EMPTY_TASK_ID, Map.of()));
    }
}
