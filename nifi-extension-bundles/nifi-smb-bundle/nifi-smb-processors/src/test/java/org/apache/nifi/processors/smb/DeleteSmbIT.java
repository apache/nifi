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

import org.apache.nifi.processor.Relationship;
import org.apache.nifi.services.smb.SmbjClientProviderService;
import org.apache.nifi.util.TestRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.apache.nifi.processors.smb.DeleteSmb.REL_FAILURE;
import static org.apache.nifi.processors.smb.DeleteSmb.REL_NOT_FOUND;
import static org.apache.nifi.processors.smb.DeleteSmb.REL_SUCCESS;
import static org.apache.nifi.util.TestRunners.newTestRunner;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeleteSmbIT extends SambaTestContainers {

    private static final String DIRECTORY = "directory";
    private static final String FILENAME = "file";
    private static final String FILE_PATH = DIRECTORY + "/" + FILENAME;
    private static final String TEST_CONTENT = "test_content";

    private TestRunner testRunner;

    private SmbjClientProviderService smbjClientProviderService;

    @BeforeEach
    void setUpComponents() throws Exception {
        testRunner = newTestRunner(DeleteSmb.class);
        smbjClientProviderService = configureSmbClient(testRunner, true);
    }

    @AfterEach
    void tearDownComponents() {
        testRunner.disableControllerService(smbjClientProviderService);
    }

    @Test
    void testDeleteFile() {
        createDirectory(DIRECTORY, AccessMode.READ_WRITE);
        writeFile(FILE_PATH, TEST_CONTENT, AccessMode.READ_WRITE);

        runProcessor(DIRECTORY, FILENAME, REL_SUCCESS);

        assertFalse(fileExists(FILE_PATH));
    }

    @Test
    void testDeleteFileInRootDirectory() {
        createDirectory("", AccessMode.READ_WRITE);
        writeFile(FILENAME, TEST_CONTENT, AccessMode.READ_WRITE);

        runProcessor("", FILENAME, REL_SUCCESS);

        assertFalse(fileExists(FILENAME));
    }

    @Test
    void testFileNotFound() {
        createDirectory(DIRECTORY, AccessMode.READ_WRITE);

        runProcessor(DIRECTORY, "missing_file", REL_NOT_FOUND);
    }

    @Test
    void testDirectoryNotFound() {
        runProcessor("missing_directory", FILENAME, REL_NOT_FOUND);
    }

    @Test
    void testDirectoryIsNotDeleted() {
        createDirectory(FILE_PATH, AccessMode.READ_WRITE);
        writeFile(FILE_PATH + "/child", TEST_CONTENT, AccessMode.READ_WRITE);

        runProcessor(DIRECTORY, FILENAME, REL_FAILURE);

        assertTrue(fileExists(FILE_PATH + "/child"));
    }

    @Test
    void testDeleteFailsWhenNoPermission() {
        createDirectory(DIRECTORY, AccessMode.READ_ONLY);
        writeFile(FILE_PATH, TEST_CONTENT, AccessMode.READ_ONLY);

        runProcessor(DIRECTORY, FILENAME, REL_FAILURE);

        assertTrue(fileExists(FILE_PATH));
    }

    private void runProcessor(final String path, final String filename, final Relationship expectedRelationship) {
        testRunner.enqueue("", Map.of("path", path, "filename", filename));
        testRunner.run();
        testRunner.assertAllFlowFilesTransferred(expectedRelationship, 1);
    }
}
