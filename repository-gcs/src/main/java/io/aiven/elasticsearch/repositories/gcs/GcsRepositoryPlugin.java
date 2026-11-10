/*
 * Copyright 2020 Aiven Oy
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;

import org.opensearch.action.ActionRequest;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsFilter;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.rest.RestController;
import org.opensearch.rest.RestHandler;

import io.aiven.elasticsearch.repositories.AbstractRepositoryPlugin;
import io.aiven.elasticsearch.repositories.RepositorySettingsService;

import com.google.cloud.storage.Storage;

import static io.aiven.elasticsearch.repositories.gcs.GcsClientSettings.GCS_PREFIX;

public class GcsRepositoryPlugin extends AbstractRepositoryPlugin<Storage, GcsClientSettings> implements ActionPlugin {

    public static final String REPOSITORY_TYPE = "aiven-gcs";

    public GcsRepositoryPlugin(final Settings settings) {
        super(REPOSITORY_TYPE, GCS_PREFIX, settings);
    }

    protected RepositorySettingsService<Storage, GcsClientSettings> createRepositorySettingsService() {
        return new GcsSettingsProvider();
    }

    @Override
    public List<Setting<?>> getSettings() {
        final List<Setting<?>> settings = new ArrayList<>();
        Collections.addAll(settings,
                           GcsClientSettings.PRIVATE_KEY_FILE,
                           GcsClientSettings.PUBLIC_KEY_FILE,
                           GcsClientSettings.CREDENTIALS_FILE_SETTING,
                           GcsClientSettings.PROJECT_ID,
                           GcsClientSettings.CONNECTION_TIMEOUT,
                           GcsClientSettings.READ_TIMEOUT,
                           GcsClientSettings.PROXY_HOST,
                           GcsClientSettings.PROXY_PORT,
                           GcsClientSettings.PROXY_USER_NAME,
                           GcsClientSettings.PROXY_USER_PASSWORD,
                           GcsClientSettings.WRITE_BUFFER_SIZE);
        return settings;
    }

    @Override
    public List<ActionHandler<? extends ActionRequest, ? extends ActionResponse>> getActions() {
        return List.of(new ActionHandler<>(RepositoryFormatAction.INSTANCE, TransportRepositoryFormatAction.class));
    }

    @Override
    public List<RestHandler> getRestHandlers(final Settings settings,
                                             final RestController restController,
                                             final ClusterSettings clusterSettings,
                                             final IndexScopedSettings indexScopedSettings,
                                             final SettingsFilter settingsFilter,
                                             final IndexNameExpressionResolver indexNameExpressionResolver,
                                             final Supplier<DiscoveryNodes> nodesInCluster) {
        return List.of(new RestRepositoryFormatAction());
    }

}
