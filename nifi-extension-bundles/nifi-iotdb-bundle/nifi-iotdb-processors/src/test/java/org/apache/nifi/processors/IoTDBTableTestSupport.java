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
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.schema.access.SchemaNotFoundException;
import org.apache.nifi.serialization.RecordSetWriter;
import org.apache.nifi.serialization.RecordSetWriterFactory;
import org.apache.nifi.serialization.WriteResult;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.nifi.serialization.record.RecordSet;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class IoTDBTableTestSupport {

    private IoTDBTableTestSupport() {
    }

    static Object normalizeValue(final Object value) {
        if (value instanceof final Binary binary) {
            return binary.getStringValue(StandardCharsets.UTF_8);
        }
        return value;
    }

    static final class TabletSnapshot {
        final String tableName;
        final int maxRowNumber;
        final List<String> columnNames;
        final List<TSDataType> dataTypes;
        final List<ColumnCategory> categories;
        final List<Long> timestamps;
        final List<List<Object>> rows;

        TabletSnapshot(final Tablet tablet) {
            this.tableName = tablet.getTableName();
            this.maxRowNumber = tablet.getMaxRowNumber();
            final List<IMeasurementSchema> schemas = tablet.getSchemas();
            this.columnNames = new ArrayList<>();
            this.dataTypes = new ArrayList<>();
            for (final IMeasurementSchema schema : schemas) {
                this.columnNames.add(schema.getMeasurementName());
                this.dataTypes.add(schema.getType());
            }
            this.categories = new ArrayList<>(tablet.getColumnTypes());
            this.timestamps = new ArrayList<>();
            this.rows = new ArrayList<>();
            for (int row = 0; row < tablet.getRowSize(); row++) {
                timestamps.add(tablet.getTimestamp(row));
                final List<Object> rowValues = new ArrayList<>();
                for (int column = 0; column < columnNames.size(); column++) {
                    rowValues.add(normalizeValue(tablet.getValue(row, column)));
                }
                rows.add(rowValues);
            }
        }
    }

    static class FakeSession implements ITableSession {
        final List<TabletSnapshot> insertedTablets = new ArrayList<>();
        final List<String> statements = new ArrayList<>();
        SessionDataSet queryResult;
        Exception insertFailure;
        Exception queryFailure;
        Exception closeFailure;
        int closeCount;

        @Override
        public void insert(final Tablet tablet) throws StatementExecutionException, IoTDBConnectionException {
            if (insertFailure != null) {
                if (insertFailure instanceof final StatementExecutionException statementExecutionException) {
                    throw statementExecutionException;
                }
                if (insertFailure instanceof final IoTDBConnectionException connectionException) {
                    throw connectionException;
                }
                if (insertFailure instanceof final RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new IoTDBConnectionException(insertFailure);
            }
            insertedTablets.add(new TabletSnapshot(tablet));
        }

        @Override
        public void executeNonQueryStatement(final String sql) throws IoTDBConnectionException, StatementExecutionException {
            statements.add(sql);
        }

        @Override
        public SessionDataSet executeQueryStatement(final String sql) throws StatementExecutionException, IoTDBConnectionException {
            statements.add(sql);
            if (queryFailure != null) {
                if (queryFailure instanceof final StatementExecutionException statementExecutionException) {
                    throw statementExecutionException;
                }
                if (queryFailure instanceof final IoTDBConnectionException connectionException) {
                    throw connectionException;
                }
                if (queryFailure instanceof final RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new IoTDBConnectionException(queryFailure);
            }
            return queryResult;
        }

        @Override
        public SessionDataSet executeQueryStatement(final String sql, final long timeoutInMs)
                throws StatementExecutionException, IoTDBConnectionException {
            return executeQueryStatement(sql);
        }

        @Override
        public void close() throws IoTDBConnectionException {
            closeCount++;
            if (closeFailure != null) {
                if (closeFailure instanceof final IoTDBConnectionException connectionException) {
                    throw connectionException;
                }
                if (closeFailure instanceof final RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new IoTDBConnectionException(closeFailure);
            }
        }
    }

    static final class FakeSessionPool implements ITableSessionPool {
        final FakeSession session;
        int getSessionCount;
        int closeCount;

        FakeSessionPool(final FakeSession session) {
            this.session = session;
        }

        @Override
        public ITableSession getSession() throws IoTDBConnectionException {
            getSessionCount++;
            return session;
        }

        @Override
        public void close() {
            closeCount++;
        }
    }

    static final class RecordingWriterFactory extends AbstractControllerService implements RecordSetWriterFactory {
        RecordSchema schema;
        List<String> fields = new ArrayList<>();
        final List<Map<String, Object>> records = new ArrayList<>();

        @Override
        public RecordSchema getSchema(final Map<String, String> variables, final RecordSchema readSchema) {
            return readSchema;
        }

        @Override
        public RecordSetWriter createWriter(final ComponentLog logger, final RecordSchema schema, final OutputStream out, final Map<String, String> variables)
                throws SchemaNotFoundException, IOException {
            this.schema = schema;
            return new RecordSetWriter() {
                @Override
                public WriteResult write(final RecordSet recordSet) throws IOException {
                    Record record;
                    int count = 0;
                    while ((record = recordSet.next()) != null) {
                        write(record);
                        count++;
                    }
                    return WriteResult.of(count, Map.of());
                }

                @Override
                public void beginRecordSet() {
                }

                @Override
                public WriteResult finishRecordSet() {
                    return WriteResult.of(records.size(), Map.of());
                }

                @Override
                public WriteResult write(final Record record) {
                    fields = new ArrayList<>(record.getSchema().getFieldNames());
                    final Map<String, Object> values = new LinkedHashMap<>();
                    for (final String fieldName : fields) {
                        values.put(fieldName, record.getValue(fieldName));
                    }
                    records.add(values);
                    return WriteResult.of(1, Map.of());
                }

                @Override
                public String getMimeType() {
                    return "application/test+iotdb";
                }

                @Override
                public void flush() {
                }

                @Override
                public void close() {
                }
            };
        }
    }
}
