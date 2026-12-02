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
package org.apache.nifi.authorization;

import org.apache.nifi.authorization.resource.Authorizable;
import org.apache.nifi.authorization.resource.VersionedComponentAuthorizable;
import org.apache.nifi.components.ConfigurableComponent;
import org.apache.nifi.parameter.ParameterContext;
import org.apache.nifi.web.api.dto.BundleDTO;

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

public interface AuthorizableLookup {

    /**
     * Get the authorizable Controller.
     *
     * @return authorizable
     */
    Authorizable getController();

    /**
     * Get the authorizable for the given type and bundle. This will use a dummy instance of the
     * component. The intent of this method is to provide access to the PropertyDescriptors
     * prior to the component being created.
     *
     * @param type component type
     * @param bundle the bundle for the component
     * @return authorizable
     */
    ComponentAuthorizable getConfigurableComponent(String type, BundleDTO bundle);

    /**
     * Get the authorizable for the given ConfigurableComponent. This will use a dummy instance of
     * the component.
     *
     * @param configurableComponent the configurable component
     * @return authorizable
     */
    ComponentAuthorizable getConfigurableComponent(ConfigurableComponent configurableComponent);

    /**
     * Get the authorizable Processor.
     *
     * @param id processor id
     * @return authorizable
     */
    ComponentAuthorizable getProcessor(String id);

    /**
     * Get the authorizable for querying Provenance.
     *
     * @return authorizable
     */
    Authorizable getProvenance();

    /**
     * Get the authorizable for viewing/resetting Counters.
     *
     * @return authorizable
     */
    Authorizable getCounters();

    /**
     * Get the authorizable for retrieving resources.
     *
     * @return authorizable
     */
    Authorizable getResource();

    /**
     * Get the authorizable for site to site.
     *
     * @return authorizable
     */
    Authorizable getSiteToSite();

    /**
     * Get the authorizable for the flow.
     *
     * @return authorizable
     */
    Authorizable getFlow();

    /**
     * Get the authorizable public InputPort.
     *
     * @param id input port id
     * @return authorizable
     */
    PublicPortAuthorizable getPublicInputPort(String id);

    /**
     * Get the authorizable public OutputPort.
     *
     * @param id output port id
     * @return authorizable
     */
    PublicPortAuthorizable getPublicOutputPort(String id);

    /**
     * Get the authorizable InputPort.
     *
     * @param id input port id
     * @return authorizable
     */
    Authorizable getInputPort(String id);

    /**
     * Get the authorizable OutputPort.
     *
     * @param id output port id
     * @return authorizable
     */
    Authorizable getOutputPort(String id);

    /**
     * Get the authorizable Connection.
     *
     * @param id connection id
     * @return authorizable
     */
    ConnectionAuthorizable getConnection(String id);

    /**
     * Get the authorizable root ProcessGroup.
     *
     * @return authorizable
     */
    ProcessGroupAuthorizable getRootProcessGroup();

    /**
     * Get the authorizable ProcessGroup.
     *
     * @param id process group id
     * @return authorizable
     */
    ProcessGroupAuthorizable getProcessGroup(String id);

    /**
     * Get the authorizable RemoteProcessGroup.
     *
     * @param id remote process group id
     * @return authorizable
     */
    Authorizable getRemoteProcessGroup(String id);

    /**
     * Get the authorizable Label.
     *
     * @param id label id
     * @return authorizable
     */
    Authorizable getLabel(String id);

    /**
     * Get the authorizable Funnel.
     *
     * @param id funnel id
     * @return authorizable
     */
    Authorizable getFunnel(String id);

    /**
     * Get the authorizables for all controller services that meet the specified predicate. Non null
     *
     * @param groupId the group id
     * @param filter the filter
     * @return all encapsulated controller services
     */
    Set<ComponentAuthorizable> getControllerServices(String groupId, Predicate<VersionedComponentAuthorizable> filter);

    /**
     * Get the authorizable ControllerService.
     *
     * @param id controller service id
     * @return authorizable
     */
    ComponentAuthorizable getControllerService(String id);

    /**
     * Returns a {@link ConnectorManagedAuthorizableLookup} view of this lookup that resolves components within
     * Connector-managed Process Groups regardless of the owning Connector's state. Only Connector-scoped REST
     * endpoints should use this view; standard endpoints continue to use the methods directly on this interface,
     * which intentionally hide components inside Connector-managed flows unless the owning Connector is in
     * Troubleshooting mode.
     *
     * @return the Connector-managed authorizable lookup facade
     */
    ConnectorManagedAuthorizableLookup forConnectorManagedFlow();

    /**
     * Get the authorizable referencing component.
     *
     * @param controllerServiceId controller service id
     * @param id component id
     * @return authorizable
     */
    Authorizable getControllerServiceReferencingComponent(String controllerServiceId, String id);

    /**
     * Get the authorizables for components of the requested type that reference the specified Controller Service
     *
     * @param controllerServiceId controller service id
     * @param componentType type of referencing component to be returned
     * @return referencing component authorizables
     */
    List<Authorizable> getControllerServiceReferencingComponents(String controllerServiceId, Class<? extends Authorizable> componentType);

    /**
     * Get the authorizable ReportingTask.
     *
     * @param id reporting task id
     * @return authorizable
     */
    ComponentAuthorizable getReportingTask(String id);

    /**
     * Get the authorizable FlowAnalysisRule
     *
     * @param id flow analysis rule id
     * @return authorizable
     */
    ComponentAuthorizable getFlowAnalysisRule(String id);

    /**
     * Get the authorizables for all parameter providers that meet the specified predicate. Non null
     *
     * @param filter predicate to filter which parameter providers should be included
     * @return all parameter providers that meet the specified filter
     */
    Set<ComponentAuthorizable> getParameterProviders(Predicate<org.apache.nifi.authorization.resource.ComponentAuthorizable> filter);

    /**
     * Get the authorizable ParameterProvider.
     *
     * @param id parameter provider id
     * @return authorizable
     */
    ComponentAuthorizable getParameterProvider(String id);

    /**
     * Get the authorizable FlowRegistryClient.
     *
     * @param id reporting task id
     * @return authorizable
     */
    ComponentAuthorizable getFlowRegistryClient(String id);

    /**
     * Get the authorizable Parameter Context
     *
     * @param id the ID of the Parameter Context
     * @return authorizable
     */
    ParameterContext getParameterContext(String id);

    /**
     * Get the authorizable for Parameter Contexts
     * @return authorizable
     */
    Authorizable getParameterContexts();

    /**
     * Get the authorizable for Connectors
     * @return authorizable
     */
    Authorizable getConnectors();

    /**
     * Get the authorizable connectable. Note this does not include RemoteGroupPorts.
     *
     * @param id connectable id
     * @return authorizable
     */
    Authorizable getLocalConnectable(String id);

    /**
     * Get the snippet of authorizable's.
     *
     * @param id snippet id
     * @return snippet of authorizable's
     */
    SnippetAuthorizable getSnippet(String id);

    /**
     * Get the {@link Authorizable} that represents the resource of users and user groups.
     * @return authorizable
     */
    Authorizable getTenant();

    /**
     * Get the authorizable for access all policies.
     *
     * @return authorizable
     */
    Authorizable getPolicies();

    /**
     * Get the authorizable for the policy of the policy id.
     *
     * @param id id
     * @return authorizable
     */
    Authorizable getAccessPolicyById(String id);

    /**
     * Get the authorizable for the policy of the specified resource.
     *
     * @param resource resource
     * @return authorizable
     */
    Authorizable getAccessPolicyByResource(String resource);

    /**
     * Get the authorizable of the specified resource.
     *
     * @param resource resource
     * @return authorizable
     */
    Authorizable getAuthorizableFromResource(final String resource);

    /**
     * Get the authorizable for the connector with the given ID
     * @param connectorId the ID of the connector
     * @return authorizable
     */
    Authorizable getConnector(String connectorId);

    /**
     * Get the authorizable governing access to an Asset referenced by a Connector configuration
     *
     * @param connectorId the ID of the connector that must own the referenced Asset
     * @param assetId the ID of the referenced Asset
     * @return Authorizable for the Asset owned by the Connector
     */
    Authorizable getConnectorAsset(String connectorId, String assetId);

    /**
     * Get the authorizable for the Parameter Provider that backs a Secret referenced by a connector configuration
     *
     * @param secretProviderId the identifier of the Parameter Provider, if known
     * @param secretProviderName the name of the Parameter Provider, if known
     * @param fullyQualifiedSecretName the fully qualified Secret name, whose leading segment identifies the provider name
     * @return the authorizable for the Parameter Provider that backs the referenced Secret
     */
    Authorizable getConnectorSecretProvider(String secretProviderId, String secretProviderName, String fullyQualifiedSecretName);

    /**
     * Get the authorizable for access to the System resource.
     *
     * @return authorizable
     */
    Authorizable getSystem();

}
