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

package org.apache.nifi.processors.email;

import com.icegreen.greenmail.user.GreenMailUser;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.ServerSetupTest;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.oauth2.AccessToken;
import org.apache.nifi.oauth2.OAuth2AccessTokenProvider;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.PropertyMigrationResult;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.integration.mail.inbound.AbstractMailReceiver;
import org.springframework.integration.mail.inbound.ImapMailReceiver;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TestConsumeEmail {

    private static final String SENDER_ADDRESS = "sender@nifi.apache.org";
    private static final String RECIPIENT_ADDRESS = "test@nifi.apache.org";
    private static final String RECIPIENT_USER = "recipient-user";
    private static final String RECIPIENT_PASSWORD = UUID.randomUUID().toString();
    private static final String INBOX_FOLDER = "INBOX";

    private GreenMail imapServer;
    private GreenMail popServer;
    private GreenMailUser imapUser;
    private GreenMailUser popUser;

    @BeforeEach
    void setUp() {
        imapServer = new GreenMail(ServerSetupTest.IMAP);
        imapServer.start();
        popServer = new GreenMail(ServerSetupTest.POP3);
        popServer.start();

        setUsers();
    }

    @AfterEach
    void cleanUp() {
        imapServer.stop();
        popServer.stop();
    }

    @Test
    void testConsumeIMAP4() throws Exception {
        final TestRunner runner = TestRunners.newTestRunner(new ConsumeIMAP());
        runner.setProperty(ConsumeIMAP.HOST, ServerSetupTest.IMAP.getBindAddress());
        runner.setProperty(ConsumeIMAP.PORT, String.valueOf(ServerSetupTest.IMAP.getPort()));
        runner.setProperty(ConsumeIMAP.USER, RECIPIENT_USER);
        runner.setProperty(ConsumeIMAP.PASSWORD, RECIPIENT_PASSWORD);
        runner.setProperty(ConsumeIMAP.FOLDER, INBOX_FOLDER);
        runner.setProperty(ConsumeIMAP.USE_SSL, Boolean.FALSE.toString());

        addMessage("testConsumeImap1", imapUser);
        addMessage("testConsumeImap2", imapUser);

        runner.run();

        runner.assertTransferCount(ConsumeIMAP.REL_SUCCESS, 2);
        final List<MockFlowFile> messages = runner.getFlowFilesForRelationship(ConsumeIMAP.REL_SUCCESS);
        String result = new String(runner.getContentAsByteArray(messages.getFirst()));

        assertTrue(result.contains("test test test chocolate"));
        assertTrue(result.contains(SENDER_ADDRESS));
        assertTrue(result.contains("testConsumeImap1"));
    }

    @Test
    void testConsumePOP3() throws Exception {
        final TestRunner runner = TestRunners.newTestRunner(new ConsumePOP3());
        runner.setProperty(ConsumePOP3.HOST, ServerSetupTest.POP3.getBindAddress());
        runner.setProperty(ConsumePOP3.PORT, String.valueOf(ServerSetupTest.POP3.getPort()));
        runner.setProperty(ConsumePOP3.USER, RECIPIENT_USER);
        runner.setProperty(ConsumePOP3.PASSWORD, RECIPIENT_PASSWORD);
        runner.setProperty(ConsumePOP3.FOLDER, INBOX_FOLDER);

        addMessage("testConsumePop1", popUser);
        addMessage("testConsumePop2", popUser);

        runner.run();

        runner.assertTransferCount(ConsumePOP3.REL_SUCCESS, 2);
        final List<MockFlowFile> messages = runner.getFlowFilesForRelationship(ConsumePOP3.REL_SUCCESS);
        String result = new String(runner.getContentAsByteArray(messages.getFirst()));

        assertTrue(result.contains("test test test chocolate"));
        assertTrue(result.contains(SENDER_ADDRESS));
        assertTrue(result.contains("Pop1"));
    }

    @Test
    void testValidProtocols() {
        AbstractEmailProcessor<? extends AbstractMailReceiver> consume = new ConsumeIMAP();
        TestRunner runner = TestRunners.newTestRunner(consume);
        runner.setProperty(ConsumeIMAP.USE_SSL, "false");

        assertEquals("imap", consume.getProtocol(runner.getProcessContext()));

        runner = TestRunners.newTestRunner(consume);
        runner.setProperty(ConsumeIMAP.USE_SSL, "true");

        assertEquals("imaps", consume.getProtocol(runner.getProcessContext()));

        consume = new ConsumePOP3();

        assertEquals("pop3", consume.getProtocol(runner.getProcessContext()));
    }

    @Test
    void testServerReconnected() throws Exception {
        final TestRunner runner = TestRunners.newTestRunner(new ConsumeIMAP());
        setImapServerProperties(runner);

        addMessage("testServerReconnected-1", imapUser);

        runner.run(1, false, true);
        runner.assertTransferCount(ConsumeIMAP.REL_SUCCESS, 1);

        imapServer.stop();

        final AssertionError assertionError = assertThrows(AssertionError.class, () -> runner.run(1, false, false));
        final Throwable cause = assertionError.getCause();
        assertInstanceOf(ProcessException.class, cause);
        final Throwable processExceptionCause = cause.getCause();
        assertInstanceOf(MessagingException.class, processExceptionCause);

        // Configure replacement server on different port for verified reconnection
        final GreenMail replacementServer = new GreenMail(ServerSetupTest.IMAP.port(0));
        try {
            replacementServer.start();
            final GreenMailUser replacementUser = replacementServer.setUser(RECIPIENT_ADDRESS, RECIPIENT_USER, RECIPIENT_PASSWORD);
            final int replacementPort = replacementServer.getImap().getPort();
            runner.setProperty(ConsumeIMAP.PORT, Integer.toString(replacementPort));

            addMessage("testServerReconnected-2", replacementUser);

            runner.clearTransferState();
            runner.run(1, false, false);
            runner.assertTransferCount(ConsumeIMAP.REL_SUCCESS, 1);
        } finally {
            replacementServer.stop();
        }
    }

    @Test
    void testStopWithoutTrigger() {
        final TestRunner runner = TestRunners.newTestRunner(new ConsumeIMAP());
        setImapServerProperties(runner);

        // Scheduled and stopped before any trigger: OnStopped must not fail on uninitialized state
        runner.run(0);

        runner.assertTransferCount(ConsumeIMAP.REL_SUCCESS, 0);
    }

    @Test
    void testAccessTokenRefreshRetainsReceivedMessages() throws Exception {
        final ImapMailReceiver firstReceiver = mock(ImapMailReceiver.class);
        when(firstReceiver.receive()).thenReturn(new Object[]{
                createMessage("token-refresh-1"), createMessage("token-refresh-2"), createMessage("token-refresh-3")
        });
        final ImapMailReceiver secondReceiver = mock(ImapMailReceiver.class);
        when(secondReceiver.receive()).thenReturn(new Object[0]);

        final MockReceiverConsumeIMAP processor = new MockReceiverConsumeIMAP(List.of(firstReceiver, secondReceiver));
        final TestRunner runner = TestRunners.newTestRunner(processor);
        final MockAccessTokenProvider accessTokenProvider = new MockAccessTokenProvider();
        accessTokenProvider.setAccessToken("first-token");
        runner.addControllerService("oauth2", accessTokenProvider);
        runner.enableControllerService(accessTokenProvider);

        runner.setProperty(ConsumeIMAP.HOST, ServerSetupTest.IMAP.getBindAddress());
        runner.setProperty(ConsumeIMAP.PORT, String.valueOf(ServerSetupTest.IMAP.getPort()));
        runner.setProperty(ConsumeIMAP.AUTHORIZATION_MODE, AbstractEmailProcessor.OAUTH_AUTHORIZATION_MODE.getValue());
        runner.setProperty(ConsumeIMAP.OAUTH2_ACCESS_TOKEN_PROVIDER, "oauth2");
        runner.setProperty(ConsumeIMAP.USER, RECIPIENT_USER);
        runner.setProperty(ConsumeIMAP.FOLDER, INBOX_FOLDER);
        runner.setProperty(ConsumeIMAP.FETCH_SIZE, "3");
        runner.setProperty(ConsumeIMAP.USE_SSL, Boolean.FALSE.toString());

        // First trigger receives three Messages from the server and transfers one
        runner.run(1, false, true);
        runner.assertTransferCount(ConsumeIMAP.REL_SUCCESS, 1);

        // Token refreshed: the Receiver is rebuilt, the remaining queued Messages must not be lost
        accessTokenProvider.setAccessToken("second-token");
        runner.run(2, false, false);

        runner.assertTransferCount(ConsumeIMAP.REL_SUCCESS, 3);
        final List<String> contents = new ArrayList<>();
        for (final MockFlowFile flowFile : runner.getFlowFilesForRelationship(ConsumeIMAP.REL_SUCCESS)) {
            contents.add(new String(runner.getContentAsByteArray(flowFile)));
        }
        assertTrue(contents.get(1).contains("token-refresh-2"));
        assertTrue(contents.get(2).contains("token-refresh-3"));

        verify(firstReceiver).destroy();
        assertEquals(2, processor.getReceiversBuilt(), "Receiver must be rebuilt only once per token change");
        // One request in OnScheduled and one per trigger, including the triggers that rebuild the Receiver
        assertEquals(4, accessTokenProvider.getAccessDetailsRequests());
    }

    @Test
    void testMigrateProperties() {
        final TestRunner runner = TestRunners.newTestRunner(ConsumeIMAP.class);
        final Map<String, String> expectedRenamed = Map.ofEntries(
                Map.entry("host", AbstractEmailProcessor.HOST.getName()),
                Map.entry("port", AbstractEmailProcessor.PORT.getName()),
                Map.entry("authorization-mode", AbstractEmailProcessor.AUTHORIZATION_MODE.getName()),
                Map.entry("oauth2-access-token-provider", AbstractEmailProcessor.OAUTH2_ACCESS_TOKEN_PROVIDER.getName()),
                Map.entry("user", AbstractEmailProcessor.USER.getName()),
                Map.entry("password", AbstractEmailProcessor.PASSWORD.getName()),
                Map.entry("folder", AbstractEmailProcessor.FOLDER.getName()),
                Map.entry("fetch.size", AbstractEmailProcessor.FETCH_SIZE.getName()),
                Map.entry("delete.messages", AbstractEmailProcessor.SHOULD_DELETE_MESSAGES.getName()),
                Map.entry("connection.timeout", AbstractEmailProcessor.CONNECTION_TIMEOUT.getName())
        );

        final PropertyMigrationResult propertyMigrationResult = runner.migrateProperties();
        assertEquals(expectedRenamed, propertyMigrationResult.getPropertiesRenamed());
    }

    private void setImapServerProperties(final TestRunner runner) {
        runner.setProperty(ConsumeIMAP.HOST, ServerSetupTest.IMAP.getBindAddress());
        runner.setProperty(ConsumeIMAP.PORT, String.valueOf(ServerSetupTest.IMAP.getPort()));
        runner.setProperty(ConsumeIMAP.USER, RECIPIENT_USER);
        runner.setProperty(ConsumeIMAP.PASSWORD, RECIPIENT_PASSWORD);
        runner.setProperty(ConsumeIMAP.FOLDER, INBOX_FOLDER);
        runner.setProperty(ConsumeIMAP.USE_SSL, Boolean.FALSE.toString());
    }

    private void setUsers() {
        imapUser = imapServer.setUser(RECIPIENT_ADDRESS, RECIPIENT_USER, RECIPIENT_PASSWORD);
        popUser = popServer.setUser(RECIPIENT_ADDRESS, RECIPIENT_USER, RECIPIENT_PASSWORD);
    }

    private MimeMessage createMessage(final String testName) throws MessagingException {
        final MimeMessage message = new MimeMessage(Session.getInstance(new Properties()));
        message.setFrom(new InternetAddress(SENDER_ADDRESS));
        message.addRecipient(Message.RecipientType.TO, new InternetAddress(RECIPIENT_ADDRESS));
        message.setSubject("Test email" + testName);
        message.setText(testName);
        message.saveChanges();
        return message;
    }

    private static class MockReceiverConsumeIMAP extends ConsumeIMAP {
        private final List<ImapMailReceiver> receivers;
        private int receiversBuilt;

        MockReceiverConsumeIMAP(final List<ImapMailReceiver> receivers) {
            this.receivers = receivers;
        }

        @Override
        protected ImapMailReceiver buildMessageReceiver(final ProcessContext processContext) {
            buildUrl(processContext);
            final ImapMailReceiver receiver = receivers.get(Math.min(receiversBuilt, receivers.size() - 1));
            receiversBuilt++;
            return receiver;
        }

        int getReceiversBuilt() {
            return receiversBuilt;
        }
    }

    private static class MockAccessTokenProvider extends AbstractControllerService implements OAuth2AccessTokenProvider {
        private final AtomicReference<AccessToken> accessToken = new AtomicReference<>();
        private final AtomicInteger accessDetailsRequests = new AtomicInteger();

        void setAccessToken(final String token) {
            accessToken.set(new AccessToken(token, null, "Bearer", 3600L, null));
        }

        @Override
        public AccessToken getAccessDetails() {
            accessDetailsRequests.incrementAndGet();
            return accessToken.get();
        }

        int getAccessDetailsRequests() {
            return accessDetailsRequests.get();
        }
    }

    void addMessage(final String testName, final GreenMailUser user) throws MessagingException {
        Properties prop = new Properties();
        Session session = Session.getDefaultInstance(prop);
        MimeMessage message = new MimeMessage(session);
        message.setFrom(new InternetAddress(SENDER_ADDRESS));
        message.addRecipient(Message.RecipientType.TO, new InternetAddress(RECIPIENT_ADDRESS));
        message.setSubject("Test email" + testName);
        message.setText("test test test chocolate");
        user.deliver(message);
    }
}
