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
package org.apache.nifi.processors;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.pool.TableSessionPoolBuilder;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.util.StandardValidators;

import java.util.List;
import java.util.Set;

public abstract class AbstractIoTDBTable extends AbstractProcessor {
    private static final int DEFAULT_IOTDB_PORT = 6667;

    static final PropertyDescriptor IOTDB_HOST = new PropertyDescriptor.Builder()
            .name("Host")
            .description("IoTDB server host address")
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(true)
            .build();

    static final PropertyDescriptor IOTDB_PORT = new PropertyDescriptor.Builder()
            .name("Port")
            .description("IoTDB server port number")
            .defaultValue(String.valueOf(DEFAULT_IOTDB_PORT))
            .addValidator(StandardValidators.PORT_VALIDATOR)
            .required(true)
            .build();

    static final PropertyDescriptor USERNAME = new PropertyDescriptor.Builder()
            .name("Username")
            .description("Username for access to IoTDB")
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(true)
            .build();

    static final PropertyDescriptor PASSWORD = new PropertyDescriptor.Builder()
            .name("Password")
            .description("Password for access to IoTDB")
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(true)
            .sensitive(true)
            .build();

    protected static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("Processing succeeded")
            .build();

    protected static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("Processing failed")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            IOTDB_HOST,
            IOTDB_PORT,
            USERNAME,
            PASSWORD
    );

    private static final Set<Relationship> RELATIONSHIPS = Set.of(
            REL_SUCCESS,
            REL_FAILURE
    );

    private volatile ITableSessionPool sessionPool;
    private volatile String transitUri;

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @OnScheduled
    public synchronized void onScheduled(final ProcessContext context) {
        if (sessionPool == null) {
            final String host = context.getProperty(IOTDB_HOST).getValue();
            final int port = Integer.parseInt(context.getProperty(IOTDB_PORT).getValue());
            final String username = context.getProperty(USERNAME).getValue();
            final String password = context.getProperty(PASSWORD).getValue();
            final int maxSize = Math.max(1, context.getMaxConcurrentTasks());

            sessionPool = createSessionPool(host, port, username, password, maxSize);
            transitUri = "iotdb://%s:%d".formatted(host, port);
        }
    }

    protected ITableSessionPool createSessionPool(
            final String host,
            final int port,
            final String username,
            final String password,
            final int maxSize) {
        return new TableSessionPoolBuilder()
                .nodeUrls(List.of(formatNodeUrl(host, port)))
                .user(username)
                .password(password)
                .maxSize(maxSize)
                .build();
    }

    @OnStopped
    public synchronized void onStopped() {
        if (sessionPool != null) {
            try {
                sessionPool.close();
            } catch (final Exception e) {
                getLogger().warn("IoTDB table session pool close failed", e);
            }
            sessionPool = null;
        }
        transitUri = null;
    }

    protected ITableSessionPool getSessionPool() {
        return sessionPool;
    }

    protected String getTransitUri() {
        return transitUri;
    }

    protected static String formatNodeUrl(final String host, final int port) {
        if (host.contains(":") && !host.startsWith("[")) {
            return "[%s]:%d".formatted(host, port);
        }
        return "%s:%d".formatted(host, port);
    }

    protected static void useDatabase(final ITableSession tableSession, final String database)
            throws IoTDBConnectionException, StatementExecutionException {
        if (database == null) {
            return;
        }
        final String trimmed = database.trim();
        if (!trimmed.isEmpty()) {
            tableSession.executeNonQueryStatement("USE " + quoteIdentifier(trimmed));
        }
    }

    protected static String quoteIdentifier(final String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }
}
