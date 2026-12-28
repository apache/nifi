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
package org.apache.nifi.processors.smb;

import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.documentation.UseCase;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.services.smb.SmbClientProviderService;
import org.apache.nifi.services.smb.SmbClientService;
import org.apache.nifi.services.smb.SmbException;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.nifi.expression.ExpressionLanguageScope.FLOWFILE_ATTRIBUTES;
import static org.apache.nifi.processor.util.StandardValidators.ATTRIBUTE_EXPRESSION_LANGUAGE_VALIDATOR;

@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@Tags({"samba", "smb", "cifs", "files", "delete", "remove"})
@CapabilityDescription("Deletes a file from an SMB Share.")
@UseCase(
        description = "Delete source file only after its processing completed",
        configuration = """
                Retrieve a file from an SMB Share, e.g. using 'ListSmb' and 'FetchSmb'.
                Process the file using any combination of processors.
                Store the resulting file to a destination, e.g. using 'PutFile'.
                Using 'DeleteSmb', delete the file from the SMB Share only after the result has been stored.
                """
)
@UseCase(
        description = "Delete file without fetching it",
        configuration = """
                List the files to delete on an SMB Share using 'ListSmb', e.g. setting "Minimum File Age" to select only old files.
                Connect the 'success' relationship of 'ListSmb' directly to 'DeleteSmb'.
                Keep the default value of "Remote File" in 'DeleteSmb', which uses the attributes written by 'ListSmb'.
                """
)
@SeeAlso({ListSmb.class, FetchSmb.class, GetSmbFile.class, PutSmbFile.class})
@WritesAttributes({
        @WritesAttribute(attribute = DeleteSmb.ERROR_CODE_ATTRIBUTE, description = "The error code returned by SMB when the deletion of a file fails."),
        @WritesAttribute(attribute = DeleteSmb.ERROR_MESSAGE_ATTRIBUTE, description = "The error message returned by SMB when the deletion of a file fails.")
})
public class DeleteSmb extends AbstractProcessor {

    public static final String ERROR_CODE_ATTRIBUTE = "error.code";
    public static final String ERROR_MESSAGE_ATTRIBUTE = "error.message";

    public static final String UNCATEGORIZED_ERROR = "-2";

    static final long ERROR_CODE_OBJECT_NAME_NOT_FOUND = 0xC0000034L;
    static final long ERROR_CODE_OBJECT_PATH_NOT_FOUND = 0xC000003AL;

    public static final PropertyDescriptor SMB_CLIENT_PROVIDER_SERVICE = new PropertyDescriptor.Builder()
            .name("SMB Client Provider Service")
            .description("Specifies the SMB client provider to use for creating SMB connections.")
            .required(true)
            .identifiesControllerService(SmbClientProviderService.class)
            .build();

    public static final PropertyDescriptor REMOTE_FILE = new PropertyDescriptor.Builder()
            .name("Remote File")
            .description("The full path of the file to be deleted from the remote server.")
            .required(true)
            .expressionLanguageSupported(FLOWFILE_ATTRIBUTES)
            .defaultValue("${path}/${filename}")
            .addValidator(ATTRIBUTE_EXPRESSION_LANGUAGE_VALIDATOR)
            .build();

    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("All FlowFiles, for which an existing file has been deleted, are routed to this relationship")
            .build();

    public static final Relationship REL_NOT_FOUND = new Relationship.Builder()
            .name("not found")
            .description("All FlowFiles, for which the file to delete did not exist, are routed to this relationship")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("All FlowFiles, for which an existing file could not be deleted, are routed to this relationship")
            .build();

    private static final Set<Relationship> RELATIONSHIPS = Set.of(
            REL_SUCCESS,
            REL_NOT_FOUND,
            REL_FAILURE
    );

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            SMB_CLIENT_PROVIDER_SERVICE,
            REMOTE_FILE
    );

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        final FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final Map<String, String> attributes = flowFile.getAttributes();
        final String filePath = context.getProperty(REMOTE_FILE).evaluateAttributeExpressions(flowFile).getValue();
        final SmbClientProviderService clientProviderService = context.getProperty(SMB_CLIENT_PROVIDER_SERVICE).asControllerService(SmbClientProviderService.class);

        try (SmbClientService client = clientProviderService.getClient(getLogger(), attributes)) {
            client.deleteFile(filePath);
        } catch (final SmbException e) {
            if (e.getErrorCode() == ERROR_CODE_OBJECT_NAME_NOT_FOUND || e.getErrorCode() == ERROR_CODE_OBJECT_PATH_NOT_FOUND) {
                getLogger().debug("File {} to delete was not found", filePath);
                session.transfer(flowFile, REL_NOT_FOUND);
            } else {
                handleFailure(session, flowFile, filePath, String.valueOf(e.getErrorCode()), e);
            }
            return;
        } catch (final Exception e) {
            handleFailure(session, flowFile, filePath, UNCATEGORIZED_ERROR, e);
            return;
        }

        final String transitUri = "%s/%s".formatted(clientProviderService.getServiceLocation(attributes), filePath);
        session.getProvenanceReporter().invokeRemoteProcess(flowFile, transitUri, "Object deleted");
        session.transfer(flowFile, REL_SUCCESS);
    }

    private void handleFailure(final ProcessSession session, FlowFile flowFile, final String filePath, final String errorCode, final Exception e) {
        getLogger().error("Could not delete file {}", filePath, e);
        flowFile = session.putAttribute(flowFile, ERROR_CODE_ATTRIBUTE, errorCode);
        flowFile = session.putAttribute(flowFile, ERROR_MESSAGE_ATTRIBUTE, e.getMessage());
        flowFile = session.penalize(flowFile);
        session.transfer(flowFile, REL_FAILURE);
    }
}
