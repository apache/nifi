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
package org.apache.nifi.processors.standard.util;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.context.PropertyContext;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.util.file.transfer.FileInfo;
import org.apache.nifi.util.MockPropertyContext;
import org.apache.sshd.common.CommonModuleProperties;
import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.common.util.io.IoUtils;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.server.session.ServerSession;
import org.apache.sshd.sftp.SftpModuleProperties;
import org.apache.sshd.sftp.client.SftpClient;
import org.apache.sshd.sftp.server.SftpEventListener;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestServerSFTPTransfer {

    private static final String LOCALHOST = "127.0.0.1";

    private static final String USERNAME = "user";

    private static final String PASSWORD = UUID.randomUUID().toString();

    private static final String DIR_1 = "dir1";
    private static final String DIR_2 = "dir2";
    private static final String LINKED_DIRECTORY = "linked-directory";
    private static final String LINKED_FILE = "linked-file";
    private static final String NESTED_LINK = "nested-link";
    private static final String EMPTY_DIRECTORY = "dir4";

    private static final String DIR_1_CHILD_1 = "child1";
    private static final String DIR_1_CHILD_2 = "child2";

    private static final String FILE_1 = "file1.txt";
    private static final String FILE_2 = "file2.txt";
    private static final String DOT_FILE = ".foo.txt";

    private static final String FIRST_LEVEL_NESTED_DIRECTORY = "first-level-nested";
    private static final String SECOND_LEVEL_NESTED_DIRECTORY = "second-level-nested";

    private static final boolean FILTERING_ENABLED = true;

    @TempDir
    File serverDirectory;

    private SshServer sshServer;

    private final AtomicReference<Map<String, ?>> modifiedAttributes = new AtomicReference<>();

    @BeforeEach
    public void setupFiles() throws IOException {
        writeFile(DIR_1, DIR_1_CHILD_1, FILE_1);
        writeFile(DIR_1, DIR_1_CHILD_1, FILE_2);
        writeFile(DIR_1, DIR_1_CHILD_1, DOT_FILE);

        writeFile(DIR_1, DIR_1_CHILD_2, FILE_1);
        writeFile(DIR_1, DIR_1_CHILD_2, FILE_2);
        writeFile(DIR_1, DIR_1_CHILD_2, DOT_FILE);

        writeFile(DIR_2, FILE_1);
        writeFile(DIR_2, FILE_2);
        writeFile(DIR_2, DOT_FILE);

        final File linkedDirectory = new File(serverDirectory, LINKED_DIRECTORY);
        final File linkedDirectoryTarget = new File(serverDirectory.getAbsolutePath(), DIR_1);
        Files.createSymbolicLink(linkedDirectory.toPath(), linkedDirectoryTarget.toPath());

        final File secondDirectory = new File(serverDirectory, DIR_2);
        final File linkedFile = new File(serverDirectory, LINKED_FILE);
        final File linkedFileTarget = new File(secondDirectory, FILE_1);
        Files.createSymbolicLink(linkedFile.toPath(), linkedFileTarget.toPath());

        final File emptyDirectory = new File(serverDirectory, EMPTY_DIRECTORY);
        assertTrue(emptyDirectory.mkdirs());

        final File firstLevelNestedDirectory = new File(serverDirectory, FIRST_LEVEL_NESTED_DIRECTORY);
        assertTrue(firstLevelNestedDirectory.mkdirs());
        final File secondLevelNestedDirectory = new File(firstLevelNestedDirectory, SECOND_LEVEL_NESTED_DIRECTORY);
        assertTrue(secondLevelNestedDirectory.mkdirs());

        // Create nested link for verifying expected directory path resolution
        final File nestedLink = new File(secondLevelNestedDirectory, NESTED_LINK);
        Files.createSymbolicLink(nestedLink.toPath(), linkedDirectoryTarget.toPath());

        startServer();
    }

    @AfterEach
    public void stopServer() throws IOException {
        sshServer.stop(true);
    }

    @Test
    public void testGetListingSimple() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_2);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());

            final FileInfo file1Info = listing.stream().filter(f -> f.getFileName().equals(FILE_1)).findFirst().orElse(null);
            assertNotNull(file1Info);
            assertFalse(file1Info.isDirectory());

            final FileInfo file2Info = listing.stream().filter(f -> f.getFileName().equals(FILE_2)).findFirst().orElse(null);
            assertNotNull(file2Info);
            assertFalse(file2Info.isDirectory());
        }
    }

    @Test
    public void testGetListingSimpleWithDotFiles() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_2);
        properties.put(SFTPTransfer.IGNORE_DOTTED_FILES, "false");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(3, listing.size());

            final FileInfo dotFileInfo = listing.stream().filter(f -> f.getFileName().equals(DOT_FILE)).findFirst().orElse(null);
            assertNotNull(dotFileInfo);
        }
    }

    @Test
    public void testGetListingWithoutRecursiveSearch() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_1);
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "false");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(0, listing.size());
        }
    }

    @Test
    public void testGetListingWithRecursiveSearch() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_1);
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(4, listing.size());
        }
    }

    @Test
    public void testGetListingWithoutSymlinks() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");
        properties.put(SFTPTransfer.FOLLOW_SYMLINK, "false");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(6, listing.size());
        }
    }

    @Test
    public void testGetListingWithSymlinks() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");
        properties.put(SFTPTransfer.FOLLOW_SYMLINK, "true");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(15, listing.size(), "Expected number of linked files not found");
        }
    }

    @Test
    public void testGetListingWithSymlinksNestedDirectory() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");
        properties.put(SFTPTransfer.FOLLOW_SYMLINK, "true");
        properties.put(SFTPTransfer.REMOTE_PATH, FIRST_LEVEL_NESTED_DIRECTORY);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(4, listing.size(), "Expected number of nested linked files not found");
        }
    }

    @Test
    public void testGetListingWithBatchSize() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_1);
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");

        // first listing is without batch size and shows 4 results
        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(4, listing.size());
        }

        // set a batch size of 2 and ensure we get 2 results
        properties.put(SFTPTransfer.REMOTE_POLL_BATCH_SIZE, "2");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());
        }
    }

    @Test
    public void testGetListingWithFileFilter() throws IOException {
        final String fileFilterRegex = "file1.*";

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_1);
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");
        properties.put(SFTPTransfer.FILE_FILTER_REGEX, fileFilterRegex);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());

            listing.forEach(f -> assertTrue(f.getFileName().matches(fileFilterRegex)));
        }
    }

    @Test
    public void testGetListingWithPathFilter() throws IOException {
        final String remotePath = ".";
        final String pathFilterRegex = "dir1/child1";

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, remotePath);
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");
        properties.put(SFTPTransfer.PATH_FILTER_REGEX, pathFilterRegex);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());
        }
    }

    @Test
    public void testGetListingWhenRemotePathDoesNotExist() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, "DOES-NOT-EXIST");
        properties.put(SFTPTransfer.RECURSIVE_SEARCH, "true");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            assertThrows(FileNotFoundException.class, () -> transfer.getListing(FILTERING_ENABLED));
        }
    }

    @Test
    public void testDeleteFileWithoutPath() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_2);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            // verify the directory has two files
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());

            // issue deletes for the two files
            for (final FileInfo fileInfo : listing) {
                transfer.deleteFile(null, null, fileInfo.getFullPathFileName());
            }

            // verify there are now zero files
            final List<FileInfo> listingAfterDelete = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listingAfterDelete);
            assertEquals(0, listingAfterDelete.size());
        }
    }

    @Test
    public void testDeleteFileWithPath() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_2);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            // verify the directory has two files
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());

            // issue deletes for the two files
            for (final FileInfo fileInfo : listing) {
                final String filename = fileInfo.getFileName();
                final String path = fileInfo.getFullPathFileName().replace(filename, "");
                transfer.deleteFile(null, path, filename);
            }

            // verify there are now zero files
            final List<FileInfo> listingAfterDelete = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listingAfterDelete);
            assertEquals(0, listingAfterDelete.size());
        }
    }

    @Test
    public void testDeleteFileWhenDoesNotExist() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            assertThrows(FileNotFoundException.class, () -> transfer.deleteFile(null, null, "foo/bar/does-not-exist.txt"));
        }
    }

    @Test
    public void testDeleteDirectory() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, EMPTY_DIRECTORY);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            // verify the directory exists
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(0, listing.size());

            transfer.deleteDirectory(null, EMPTY_DIRECTORY);

            assertThrows(FileNotFoundException.class, () -> transfer.getListing(FILTERING_ENABLED));
        }
    }

    @Test
    public void testDeleteDirectoryWhenDoesNotExist() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            assertThrows(IOException.class, () -> transfer.deleteDirectory(null, "DOES-NOT-EXIST"));
        }
    }

    @Test
    public void testEnsureDirectoryExistsSimple() throws IOException {
        final String remotePath = "DOES-NOT-EXIST";
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, remotePath);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            // verify the directory does not exist
            assertThrows(FileNotFoundException.class, () -> transfer.getListing(FILTERING_ENABLED));

            final String absolutePath = transfer.getAbsolutePath(null, remotePath);
            transfer.ensureDirectoryExists(null, new File(absolutePath));

            // verify the directory now exists
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(0, listing.size());
        }
    }

    @Test
    public void testEnsureDirectoryExistsMultipleLevels() throws IOException {
        final String remotePath = "A/B/C";
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, remotePath);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            assertThrows(FileNotFoundException.class, () -> transfer.getListing(FILTERING_ENABLED));

            final String absolutePath = transfer.getAbsolutePath(null, remotePath);
            transfer.ensureDirectoryExists(null, new File(absolutePath));

            // verify the directory now exists
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(0, listing.size());
        }
    }

    @Test
    public void testEnsureDirectoryExistsWhenAlreadyExists() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_2);

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            // verify the directory already exists
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());

            final String absolutePath = transfer.getAbsolutePath(null, DIR_2);
            transfer.ensureDirectoryExists(null, new File(absolutePath));
        }
    }

    @Test
    public void testEnsureDirectoryExistsWithDirectoryListingDisabled() throws IOException {
        final String remotePath = "DOES-NOT-EXIST";
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, remotePath);
        properties.put(SFTPTransfer.DISABLE_DIRECTORY_LISTING, "true");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            assertThrows(FileNotFoundException.class, () -> transfer.getListing(FILTERING_ENABLED));

            final String absolutePath = transfer.getAbsolutePath(null, remotePath);
            transfer.ensureDirectoryExists(null, new File(absolutePath));

            // verify the directory now exists
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(0, listing.size());
        }
    }

    @Test
    public void testEnsureDirectoryExistsWithDirectoryListingDisabledAndAlreadyExists() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, DIR_2);
        properties.put(SFTPTransfer.DISABLE_DIRECTORY_LISTING, "true");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            // verify the directory already exists
            final List<FileInfo> listing = transfer.getListing(FILTERING_ENABLED);
            assertNotNull(listing);
            assertEquals(2, listing.size());

            final String absolutePath = transfer.getAbsolutePath(null, DIR_2);
            assertThrows(IOException.class, () -> transfer.ensureDirectoryExists(null, new File(absolutePath)));
        }
    }

    @Test
    public void testEnsureDirectoryExistsWithDirectoryListingDisabledAndParentDoesNotExist() throws IOException {
        final String remotePath = "A/B/C";

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_PATH, remotePath);
        properties.put(SFTPTransfer.DISABLE_DIRECTORY_LISTING, "true");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            assertThrows(FileNotFoundException.class, () -> transfer.getListing(FILTERING_ENABLED));

            // Should swallow exception here
            final String absolutePath = transfer.getAbsolutePath(null, remotePath);
            transfer.ensureDirectoryExists(null, new File(absolutePath));
        }
    }

    @Test
    public void testGetRemoteFileInfo() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final FileInfo fileInfo = transfer.getRemoteFileInfo(null, DIR_2, FILE_1);
            assertNotNull(fileInfo);
            assertEquals(FILE_1, fileInfo.getFileName());
        }
    }

    @Test
    public void testGetRemoteFileInfoWhenPathDoesNotExist() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final FileInfo fileInfo = transfer.getRemoteFileInfo(null, "DOES-NOT-EXIST", FILE_1);
            assertNull(fileInfo);
        }
    }

    @Test
    public void testGetRemoteFileInfoWhenFileDoesNotExist() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final FileInfo fileInfo = transfer.getRemoteFileInfo(null, DIR_2, "DOES-NOT-EXIST");
            assertNull(fileInfo);
        }
    }

    @Test
    public void testGetRemoteFileInfoWhenFileIsADirectory() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final FileInfo fileInfo = transfer.getRemoteFileInfo(null, DIR_1, DIR_1_CHILD_1);
            assertNull(fileInfo);
        }
    }

    @Test
    public void testGetRemoteFileInfoCustomAlgorithmConfiguration() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.ALGORITHM_CONFIGURATION, SFTPTransfer.AlgorithmConfiguration.CUSTOM.getValue());
        properties.put(SFTPTransfer.CIPHERS_ALLOWED, "aes256-gcm@openssh.com");
        properties.put(SFTPTransfer.KEY_EXCHANGE_ALGORITHMS_ALLOWED, "diffie-hellman-group14-sha256");
        properties.put(SFTPTransfer.MESSAGE_AUTHENTICATION_CODES_ALLOWED, "hmac-sha2-256");
        properties.put(SFTPTransfer.KEY_ALGORITHMS_ALLOWED, "ecdsa-sha2-nistp521");

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final FileInfo fileInfo = transfer.getRemoteFileInfo(null, DIR_2, FILE_1);
            assertNotNull(fileInfo);
            assertEquals(FILE_1, fileInfo.getFileName());
        }
    }

    @Test
    public void testRename() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final String source = DIR_2 + "/" + FILE_1;
            final String target = DIR_2 + "/" + FILE_1 + "-RENAMED";

            final FileInfo targetInfoBefore = transfer.getRemoteFileInfo(null, DIR_2, FILE_1 + "-RENAMED");
            assertNull(targetInfoBefore);

            transfer.rename(null, source, target);

            final FileInfo targetInfoAfter = transfer.getRemoteFileInfo(null, DIR_2, FILE_1 + "-RENAMED");
            assertNotNull(targetInfoAfter);
        }
    }

    @Test
    public void testRenameWhenSourceDoesNotExist() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final String source = DIR_2 + "/DOES-NOT-EXIST";
            final String target = DIR_2 + "/" + FILE_1 + "-RENAMED";
            assertThrows(FileNotFoundException.class, () -> transfer.rename(null, source, target));
        }
    }

    @Test
    public void testRenameWhenTargetAlreadyExists() throws IOException {
        final Map<PropertyDescriptor, String> properties = createBaseProperties();

        try (final SFTPTransfer transfer = createSFTPTransfer(properties)) {
            final String source = DIR_2 + "/" + FILE_1;
            final String target = DIR_2 + "/" + FILE_2;

            final FileInfo targetInfoBefore = transfer.getRemoteFileInfo(null, DIR_2, FILE_2);
            assertNotNull(targetInfoBefore);

            assertThrows(IOException.class, () -> transfer.rename(null, source, target));
        }
    }

    @Test
    public void testPutWithPermissions() throws IOException {
        final String permissions = "rw-rw-rw-";

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.PERMISSIONS, permissions);

        final String filename = "test-put-simple.txt";
        final String fileContent = "this is a test";

        try (final SFTPTransfer transfer = createSFTPTransfer(properties);
             final InputStream in = new ByteArrayInputStream(fileContent.getBytes(StandardCharsets.UTF_8))) {

            // Verify file does not already exist
            final FileInfo fileInfoBefore = transfer.getRemoteFileInfo(null, EMPTY_DIRECTORY, filename);
            assertNull(fileInfoBefore);

            final String fullPath = transfer.put(null, EMPTY_DIRECTORY, filename, in);
            assertNotNull(fullPath);

            // Verify file now exists
            final FileInfo fileInfoAfter = transfer.getRemoteFileInfo(null, EMPTY_DIRECTORY, filename);
            assertNotNull(fileInfoAfter);
            assertEquals(permissions, fileInfoAfter.getPermissions());

            // Verify correct content was written
            final File writtenFile = new File(serverDirectory, EMPTY_DIRECTORY + "/" + filename);
            final String retrievedContent = IOUtils.toString(writtenFile.toURI(), StandardCharsets.UTF_8);
            assertEquals(fileContent, retrievedContent);
        }
    }

    @Test
    public void testPutWithRemoteOwnerAndGroup() throws IOException {
        final int expectedOwner = 12345;
        final int expectedGroup = 23456;

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.REMOTE_OWNER, Integer.toString(expectedOwner));
        properties.put(SFTPTransfer.REMOTE_GROUP, Integer.toString(expectedGroup));

        final String filename = "test-put-owner-group.txt";
        final String fileContent = "this is a test";

        modifiedAttributes.set(null);
        try (final SFTPTransfer transfer = createSFTPTransfer(properties);
             final InputStream in = new ByteArrayInputStream(fileContent.getBytes(StandardCharsets.UTF_8))) {

            final String fullPath = transfer.put(null, EMPTY_DIRECTORY, filename, in);
            assertNotNull(fullPath);

            final Map<String, ?> attributes = modifiedAttributes.get();
            assertNotNull(attributes, "Expected the SFTP server to receive a SETSTAT request");

            assertEquals(expectedOwner, ((Number) attributes.get(IoUtils.USERID_VIEW_ATTR)).intValue());
            assertEquals(expectedGroup, ((Number) attributes.get(IoUtils.GROUPID_VIEW_ATTR)).intValue());
        }
    }

    @Test
    public void testSetAttributesWithRemoteOwnerOnly() {
        final int originalUserId = 1000;
        final int originalGroupId = 2000;
        final SftpClient.Attributes attributes = new SftpClient.Attributes()
                .owner(originalUserId, originalGroupId);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner("12345");

        requested.setAttributes(attributes);

        // SFTP v3 requires both owner and group to be configured.
        assertEquals(originalUserId, attributes.getUserId());
        assertEquals(originalGroupId, attributes.getGroupId());
    }

    @Test
    public void testSetAttributesWithRemoteGroupOnly() {
        final int originalUserId = 1000;
        final int originalGroupId = 2000;
        final SftpClient.Attributes attributes = new SftpClient.Attributes()
                .owner(originalUserId, originalGroupId);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setGroup("23456");

        requested.setAttributes(attributes);

        // SFTP v3 requires both owner and group to be configured.
        assertEquals(originalUserId, attributes.getUserId());
        assertEquals(originalGroupId, attributes.getGroupId());
    }

    @Test
    public void testSetAttributesWithInvalidRemoteOwner() {
        final int originalUserId = 1000;
        final int originalGroupId = 2000;

        final SftpClient.Attributes attributes = new SftpClient.Attributes()
                .owner(originalUserId, originalGroupId);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner("abc");
        requested.setGroup(Integer.toString(originalGroupId));

        final List<String> invalidProperties = requested.setAttributes(attributes);

        assertEquals(originalUserId, attributes.getUserId());
        assertEquals(originalGroupId, attributes.getGroupId());
        assertEquals(List.of("Remote Owner"), invalidProperties);
    }

    @Test
    public void testSetAttributesWithInvalidRemoteGroup() {
        final int originalUserId = 1000;
        final int originalGroupId = 2000;

        final SftpClient.Attributes attributes = new SftpClient.Attributes()
                .owner(originalUserId, originalGroupId);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner(Integer.toString(originalUserId));
        requested.setGroup("xyz");

        final List<String> invalidProperties = requested.setAttributes(attributes);

        assertEquals(originalUserId, attributes.getUserId());
        assertEquals(originalGroupId, attributes.getGroupId());
        assertEquals(List.of("Remote Group"), invalidProperties);
    }

    @Test
    public void testSetAttributesWithInvalidRemoteOwnerAndGroup() {
        final int originalUserId = 1000;
        final int originalGroupId = 2000;

        final SftpClient.Attributes attributes = new SftpClient.Attributes()
                .owner(originalUserId, originalGroupId);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner("abc");
        requested.setGroup("xyz");

        final List<String> invalidProperties = requested.setAttributes(attributes);

        assertEquals(originalUserId, attributes.getUserId());
        assertEquals(originalGroupId, attributes.getGroupId());
        assertEquals(List.of("Remote Owner", "Remote Group"), invalidProperties);
    }

    @Test
    public void testSetAttributesWithRemoteOwnerExceedingIntegerRange() {
        final int originalUserId = 1000;
        final int originalGroupId = 2000;

        final SftpClient.Attributes attributes = new SftpClient.Attributes()
                .owner(originalUserId, originalGroupId);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner("999999999999");
        requested.setGroup(Integer.toString(originalGroupId));

        final List<String> invalidProperties = requested.setAttributes(attributes);

        assertEquals(originalUserId, attributes.getUserId());
        assertEquals(originalGroupId, attributes.getGroupId());
        assertEquals(List.of("Remote Owner"), invalidProperties);
    }

    @Test
    public void testSetAttributesWithRemoteOwnerAndGroupForSftpV4() {
        final String originalOwner = "original-user";
        final String originalGroup = "original-group";
        final String expectedOwner = "nifi-user";
        final String expectedGroup = "nifi-group";

        final SftpClient.Attributes attributes = new SftpClient.Attributes();
        attributes.setOwner(originalOwner);
        attributes.setGroup(originalGroup);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner(expectedOwner);
        requested.setGroup(expectedGroup);

        requested.setAttributes(attributes);

        assertEquals(expectedOwner, attributes.getOwner());
        assertEquals(expectedGroup, attributes.getGroup());
    }

    @Test
    public void testSetAttributesWithRemoteOwnerOnlyForSftpV4() {
        final String originalOwner = "original-user";
        final String originalGroup = "original-group";
        final String expectedOwner = "nifi-user";

        final SftpClient.Attributes attributes = new SftpClient.Attributes();
        attributes.setOwner(originalOwner);
        attributes.setGroup(originalGroup);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setOwner(expectedOwner);

        requested.setAttributes(attributes);

        assertEquals(expectedOwner, attributes.getOwner());
        assertEquals(originalGroup, attributes.getGroup());
    }

    @Test
    public void testSetAttributesWithRemoteGroupOnlyForSftpV4() {
        final String originalOwner = "original-user";
        final String originalGroup = "original-group";
        final String expectedGroup = "nifi-group";

        final SftpClient.Attributes attributes = new SftpClient.Attributes();
        attributes.setOwner(originalOwner);
        attributes.setGroup(originalGroup);

        final SFTPTransfer.AttributesRequested requested = new SFTPTransfer.AttributesRequested();
        requested.setGroup(expectedGroup);

        requested.setAttributes(attributes);

        assertEquals(originalOwner, attributes.getOwner());
        assertEquals(expectedGroup, attributes.getGroup());
    }

    @Test
    public void testPutWithTempFilename() throws IOException {
        final String permissions = "rw-rw-rw-";

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.PERMISSIONS, permissions);
        properties.put(SFTPTransfer.TEMP_FILENAME, "temp-file.txt");

        final String filename = "test-put-simple.txt";
        final String fileContent = "this is a test";

        try (final SFTPTransfer transfer = createSFTPTransfer(properties);
             final InputStream in = new ByteArrayInputStream(fileContent.getBytes(StandardCharsets.UTF_8))) {

            // Verify file does not already exist
            final FileInfo fileInfoBefore = transfer.getRemoteFileInfo(null, EMPTY_DIRECTORY, filename);
            assertNull(fileInfoBefore);

            final String fullPath = transfer.put(null, EMPTY_DIRECTORY, filename, in);
            assertNotNull(fullPath);

            // Verify file now exists
            final FileInfo fileInfoAfter = transfer.getRemoteFileInfo(null, EMPTY_DIRECTORY, filename);
            assertNotNull(fileInfoAfter);
            assertEquals(permissions, fileInfoAfter.getPermissions());
        }
    }

    @Test
    public void testPutWithLastModifiedTime() throws IOException {
        final String permissions = "rw-rw-rw-";
        final String lastModifiedTime = "2019-09-01T11:11:11-0500";
        final long expectedLastModifiedTime = 1567354271000L;

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.PERMISSIONS, permissions);
        properties.put(SFTPTransfer.LAST_MODIFIED_TIME, lastModifiedTime);

        final String filename = "test-put-simple.txt";
        final String fileContent = "this is a test";

        try (final SFTPTransfer transfer = createSFTPTransfer(properties);
             final InputStream in = new ByteArrayInputStream(fileContent.getBytes(StandardCharsets.UTF_8))) {

            // Verify file does not already exist
            final FileInfo fileInfoBefore = transfer.getRemoteFileInfo(null, EMPTY_DIRECTORY, filename);
            assertNull(fileInfoBefore);

            final String fullPath = transfer.put(null, EMPTY_DIRECTORY, filename, in);
            assertNotNull(fullPath);

            // Verify file now exists
            final FileInfo fileInfoAfter = transfer.getRemoteFileInfo(null, EMPTY_DIRECTORY, filename);
            assertNotNull(fileInfoAfter);
            assertEquals(permissions, fileInfoAfter.getPermissions());
            assertEquals(expectedLastModifiedTime, fileInfoAfter.getLastModifiedTime());
        }
    }

    @Test
    public void testPutWhenDirectoryDoesNotExist() throws IOException {
        final String permissions = "rw-rw-rw-";

        final Map<PropertyDescriptor, String> properties = createBaseProperties();
        properties.put(SFTPTransfer.PERMISSIONS, permissions);

        final String fileContent = "this is a test";

        try (final SFTPTransfer transfer = createSFTPTransfer(properties);
             final InputStream in = new ByteArrayInputStream(fileContent.getBytes(StandardCharsets.UTF_8))) {
            assertThrows(IOException.class, () -> transfer.put(null, "DOES-NOT-EXIST", FILE_1, in));
        }
    }

    private Map<PropertyDescriptor, String> createBaseProperties() {
        final Map<PropertyDescriptor, String> properties = new HashMap<>();
        properties.put(SFTPTransfer.HOSTNAME, LOCALHOST);
        properties.put(SFTPTransfer.PORT, Integer.toString(sshServer.getPort()));
        properties.put(SFTPTransfer.USERNAME, USERNAME);
        properties.put(SFTPTransfer.PASSWORD, PASSWORD);
        properties.put(SFTPTransfer.STRICT_HOST_KEY_CHECKING, Boolean.FALSE.toString());
        return properties;
    }

    private SFTPTransfer createSFTPTransfer(final Map<PropertyDescriptor, String> properties) {
        final PropertyContext propertyContext = new MockPropertyContext(properties);
        final ComponentLog logger = Mockito.mock(ComponentLog.class);
        return new SFTPTransfer(propertyContext, logger);
    }

    private void startServer() throws IOException {
        sshServer = SshServer.setUpDefaultServer();
        // Set SFTP Version 3 for general compatibility for File Attribute operations
        SftpModuleProperties.SFTP_VERSION.set(sshServer, 3);
        CommonModuleProperties.CLOSE_WAIT_TIMEOUT.set(sshServer, Duration.ofMillis(250));
        sshServer.setHost(LOCALHOST);
        sshServer.setPasswordAuthenticator((username, password, serverSession) -> USERNAME.equals(username) && PASSWORD.equals(password));
        sshServer.setKeyPairProvider(new SimpleGeneratorHostKeyProvider());
        sshServer.setFileSystemFactory(new VirtualFileSystemFactory(serverDirectory.toPath()));
        final SftpSubsystemFactory sftpSubsystemFactory = new SftpSubsystemFactory();
        sftpSubsystemFactory.addSftpEventListener(new SftpEventListener() {
            @Override
            public void modifyingAttributes(final ServerSession session, final Path path, final Map<String, ?> attributes) {
                modifiedAttributes.set(new HashMap<>(attributes));
            }
        });
        sshServer.setSubsystemFactories(Collections.singletonList(sftpSubsystemFactory));
        sshServer.start();
    }

    private void writeFile(final String... pathElements) throws IOException {
        final Path path = Paths.get(serverDirectory.getAbsolutePath(), pathElements);
        final File parentFile = path.toFile().getParentFile();
        FileUtils.forceMkdir(parentFile);
        Files.writeString(path, path.toFile().getAbsolutePath());
    }
}
