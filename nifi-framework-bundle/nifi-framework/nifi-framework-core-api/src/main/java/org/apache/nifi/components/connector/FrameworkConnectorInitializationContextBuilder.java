/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.nifi.components.connector;

import org.apache.nifi.asset.AssetManager;
import org.apache.nifi.components.connector.secrets.SecretsManager;
import org.apache.nifi.controller.metrics.ComponentMetricReporter;
import org.apache.nifi.controller.repository.CounterRepository;
import org.apache.nifi.logging.ComponentLog;

public interface FrameworkConnectorInitializationContextBuilder {

    FrameworkConnectorInitializationContextBuilder identifier(String identifier);

    FrameworkConnectorInitializationContextBuilder name(String name);

    FrameworkConnectorInitializationContextBuilder componentLog(ComponentLog componentLog);

    FrameworkConnectorInitializationContextBuilder assetManager(AssetManager assetManager);

    FrameworkConnectorInitializationContextBuilder secretsManager(SecretsManager secretsManager);

    FrameworkConnectorInitializationContextBuilder componentBundleLookup(ComponentBundleLookup bundleLookup);

    FrameworkConnectorInitializationContextBuilder counterRepository(CounterRepository counterRepository);

    FrameworkConnectorInitializationContextBuilder componentMetricReporter(ComponentMetricReporter componentMetricReporter);

    FrameworkConnectorInitializationContextBuilder connectorNode(ConnectorNode connectorNode);

    FrameworkConnectorInitializationContext build();
}
