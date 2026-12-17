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
package org.apache.nifi.web.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Flow;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class ResponseBodyInputStreamTest {
    private static final Duration READ_TIMEOUT = Duration.ofMillis(100);
    private static final Duration WAITING_READ_TIMEOUT = Duration.ofSeconds(30);

    private static final byte[] FIRST_BYTES = "first".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SECOND_BYTES = "second".getBytes(StandardCharsets.UTF_8);
    private static final int END_OF_STREAM = -1;

    @Mock
    private Flow.Subscription subscription;

    @Test
    void testRead() throws IOException, InterruptedException {
        final ResponseBodyInputStream inputStream = new ResponseBodyInputStream(READ_TIMEOUT);
        assertSame(inputStream, inputStream.getBody().toCompletableFuture().getNow(null));

        inputStream.onSubscribe(subscription);
        verify(subscription).request(1);

        inputStream.onNext(List.of(ByteBuffer.allocate(0), ByteBuffer.wrap(FIRST_BYTES)));
        assertEquals(FIRST_BYTES[0], inputStream.read());
        verify(subscription, times(2)).request(1);

        final byte[] firstRemainingBytes = new byte[FIRST_BYTES.length - 1];
        assertEquals(firstRemainingBytes.length, inputStream.read(firstRemainingBytes));
        assertArrayEquals(Arrays.copyOfRange(FIRST_BYTES, 1, FIRST_BYTES.length), firstRemainingBytes);

        inputStream.onNext(List.of(ByteBuffer.wrap(SECOND_BYTES)));
        inputStream.onComplete();

        // Pausing between reads for longer than the Read Timeout does not fail reading data already received
        Thread.sleep(READ_TIMEOUT.multipliedBy(2).toMillis());

        assertArrayEquals(SECOND_BYTES, inputStream.readAllBytes());
        assertEquals(END_OF_STREAM, inputStream.read());
    }

    @Test
    void testReadTimeout() {
        try (ResponseBodyInputStream inputStream = new ResponseBodyInputStream(READ_TIMEOUT)) {
            inputStream.onSubscribe(subscription);

            assertThrows(HttpTimeoutException.class, inputStream::read);
            verify(subscription).cancel();
        }
    }

    @Test
    void testReadFailed() {
        try (ResponseBodyInputStream inputStream = new ResponseBodyInputStream(READ_TIMEOUT)) {
            inputStream.onSubscribe(subscription);

            final IOException failure = new IOException();
            inputStream.onError(failure);

            final IOException exception = assertThrows(IOException.class, inputStream::read);
            assertSame(failure, exception.getCause());
        }
    }

    @Test
    void testReadInterrupted() {
        try (ResponseBodyInputStream inputStream = new ResponseBodyInputStream(WAITING_READ_TIMEOUT)) {
            inputStream.onSubscribe(subscription);

            Thread.currentThread().interrupt();
            assertThrows(InterruptedIOException.class, inputStream::read);
            assertTrue(Thread.interrupted());
            verify(subscription).cancel();
        }
    }

    @Test
    void testCloseBeforeSubscribe() {
        final ResponseBodyInputStream inputStream = new ResponseBodyInputStream(READ_TIMEOUT);
        inputStream.close();

        inputStream.onSubscribe(subscription);
        verify(subscription).cancel();
        verify(subscription, never()).request(anyLong());

        assertThrows(IOException.class, inputStream::read);
    }
}
