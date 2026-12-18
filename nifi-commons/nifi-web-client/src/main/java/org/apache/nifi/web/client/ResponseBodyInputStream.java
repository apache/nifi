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

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * HTTP Response Body Subscriber providing an InputStream that fails reads after waiting longer than the Read Timeout for response header and body.
 * Read timeouts close the stream and cancel the subscription, which closes the HTTP/1.1 connection or resets the HTTP/2 stream.
 * Supports timeout handling on Java 25 and earlier in absence of backported changes for JDK-8208693.
 */
class ResponseBodyInputStream extends InputStream implements HttpResponse.BodySubscriber<InputStream> {
    private static final ByteBuffer EMPTY_BUFFER = ByteBuffer.allocate(0);

    // Identity comparison detects the end of the stream, so the marker must be a list instance that publishers cannot deliver
    private static final List<ByteBuffer> END_OF_STREAM = List.of(ByteBuffer.allocate(0));

    // Requesting one list at a time bounds queued response data to one list of buffers, so the queue does not need a fixed capacity
    private final BlockingQueue<List<ByteBuffer>> buffersQueue = new LinkedBlockingQueue<>();

    private final Duration readTimeout;

    private volatile Flow.Subscription subscription;

    private volatile boolean closed;

    private volatile Throwable failure;

    private Iterator<ByteBuffer> buffersIterator = Collections.emptyIterator();

    private ByteBuffer currentBuffer = EMPTY_BUFFER;

    private boolean endOfStream;

    ResponseBodyInputStream(final Duration readTimeout) {
        this.readTimeout = Objects.requireNonNull(readTimeout, "Read Timeout required");
    }

    /**
     * Get InputStream as a completed stage so that the HTTP Client returns the HTTP Response after receiving response headers
     *
     * @return Completed stage containing this InputStream
     */
    @Override
    public CompletionStage<InputStream> getBody() {
        return CompletableFuture.completedStage(this);
    }

    @Override
    public void onSubscribe(final Flow.Subscription subscription) {
        Objects.requireNonNull(subscription, "Subscription required");

        final boolean accepted;
        // Synchronizing with close() ensures that a subscription received after closing the stream is canceled
        synchronized (this) {
            if (closed) {
                accepted = false;
            } else {
                accepted = true;
                this.subscription = subscription;
            }
        }

        if (accepted) {
            subscription.request(1);
        } else {
            subscription.cancel();
        }
    }

    @Override
    public void onNext(final List<ByteBuffer> buffers) {
        Objects.requireNonNull(buffers, "Buffers required");

        putBuffers(buffers);
    }

    @Override
    public void onError(final Throwable throwable) {
        Objects.requireNonNull(throwable, "Throwable required");

        // Setting the failure before queuing the end of stream marker ensures that a waiting reader observes the failure after waking
        failure = throwable;
        subscription = null;
        putBuffers(END_OF_STREAM);
    }

    @Override
    public void onComplete() {
        subscription = null;
        putBuffers(END_OF_STREAM);
    }

    @Override
    public int read() throws IOException {
        final ByteBuffer buffer = getCurrentBuffer();
        return buffer == null ? -1 : buffer.get() & 0xFF;
    }

    @Override
    public int read(final byte[] bytes, final int offset, final int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        if (length == 0) {
            return 0;
        }

        final ByteBuffer buffer = getCurrentBuffer();
        if (buffer == null) {
            return -1;
        }

        final int bytesRead = Math.min(length, buffer.remaining());
        buffer.get(bytes, offset, bytesRead);
        return bytesRead;
    }

    /**
     * Get number of bytes remaining in the current buffer, which can be read without waiting for the server
     *
     * @return Number of bytes available in the current buffer
     */
    @Override
    public int available() {
        return closed ? 0 : currentBuffer.remaining();
    }

    /**
     * Close stream and cancel the subscription when the server has not sent the complete response body
     */
    @Override
    public void close() {
        final Flow.Subscription closedSubscription;
        synchronized (this) {
            if (closed) {
                return;
            }

            closed = true;
            closedSubscription = subscription;
            subscription = null;
        }

        if (closedSubscription != null) {
            closedSubscription.cancel();
        }

        // Queuing the end of stream marker wakes a reader waiting on another thread
        putBuffers(END_OF_STREAM);
    }

    private ByteBuffer getCurrentBuffer() throws IOException {
        while (!currentBuffer.hasRemaining()) {
            if (closed) {
                throw new IOException("Response body closed", failure);
            }

            // Failures take precedence over buffers already received because the response body is incomplete
            if (failure != null) {
                throw new IOException("Response body failed", failure);
            }

            if (buffersIterator.hasNext()) {
                currentBuffer = buffersIterator.next();
            } else if (endOfStream) {
                return null;
            } else {
                final List<ByteBuffer> buffers = pollBuffers();
                if (buffers == END_OF_STREAM) {
                    endOfStream = true;
                } else {
                    buffersIterator = buffers.iterator();

                    // Requesting the next list before reading the current list allows the client to receive data while the caller processes buffers
                    final Flow.Subscription currentSubscription = subscription;
                    if (currentSubscription != null) {
                        currentSubscription.request(1);
                    }
                }
            }
        }

        return currentBuffer;
    }

    private List<ByteBuffer> pollBuffers() throws IOException {
        final List<ByteBuffer> buffers;
        try {
            // Waiting for the next list of buffers is the only operation that the Read Timeout limits
            buffers = buffersQueue.poll(readTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
            close();
            Thread.currentThread().interrupt();
            final InterruptedIOException interruptedException = new InterruptedIOException("Response body read interrupted");
            interruptedException.initCause(e);
            throw interruptedException;
        }

        if (buffers == null) {
            close();
            throw new HttpTimeoutException("Response body read timed out after %d ms".formatted(readTimeout.toMillis()));
        }

        return buffers;
    }

    private void putBuffers(final List<ByteBuffer> buffers) {
        final boolean added = buffersQueue.offer(buffers);
        if (!added) {
            // Buffers Queue should be unbounded
            throw new IllegalStateException("Queue rejected additional Buffers");
        }
    }
}
