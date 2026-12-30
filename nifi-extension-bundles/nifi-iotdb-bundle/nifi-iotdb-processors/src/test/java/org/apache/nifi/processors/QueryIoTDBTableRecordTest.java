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

import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.nifi.processors.IoTDBTableTestSupport.FakeSession;
import org.apache.nifi.processors.IoTDBTableTestSupport.FakeSessionPool;
import org.apache.nifi.processors.IoTDBTableTestSupport.RecordingWriterFactory;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.utils.Binary;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class QueryIoTDBTableRecordTest {

    private static final String READER_WRITER_ID = "writer";

    private static final class TestQueryIoTDBTableRecord extends QueryIoTDBTableRecord {
        private final ITableSessionPool pool;

        private TestQueryIoTDBTableRecord(final ITableSessionPool pool) {
            this.pool = pool;
        }

        @Override
        protected ITableSessionPool createSessionPool(
                final String host, final int port, final String username, final String password, final int maxSize) {
            return pool;
        }
    }

    private static TestRunner newRunner(final TestQueryIoTDBTableRecord processor, final RecordingWriterFactory writer)
            throws InitializationException {
        final TestRunner runner = TestRunners.newTestRunner(processor);
        runner.setProperty(AbstractIoTDBTable.IOTDB_HOST, "localhost");
        runner.setProperty(AbstractIoTDBTable.USERNAME, "root");
        runner.setProperty(AbstractIoTDBTable.PASSWORD, "root");
        runner.addControllerService(READER_WRITER_ID, writer);
        runner.enableControllerService(writer);
        runner.setProperty(QueryIoTDBTableRecord.RECORD_WRITER_FACTORY, READER_WRITER_ID);
        return runner;
    }

    private static Field stringField(final String value) {
        final Field field = new Field(TSDataType.STRING);
        field.setBinaryV(new Binary(value, StandardCharsets.UTF_8));
        return field;
    }

    private static Field timestampField(final long value) {
        final Field field = new Field(TSDataType.TIMESTAMP);
        field.setLongV(value);
        return field;
    }

    private static Field longField(final long value) {
        final Field field = new Field(TSDataType.INT64);
        field.setLongV(value);
        return field;
    }

    private static Field doubleField(final double value) {
        final Field field = new Field(TSDataType.DOUBLE);
        field.setDoubleV(value);
        return field;
    }

    private static SessionDataSet dataSet(
            final List<String> names, final List<String> types, final RowRecord... rows) throws Exception {
        final SessionDataSet dataSet = mock(SessionDataSet.class);
        when(dataSet.getColumnNames()).thenReturn(names);
        when(dataSet.getColumnTypes()).thenReturn(types);
        if (rows.length == 0) {
            when(dataSet.hasNext()).thenReturn(false);
        } else {
            final Boolean[] hasNext = new Boolean[rows.length];
            for (int i = 0; i < rows.length - 1; i++) {
                hasNext[i] = Boolean.TRUE;
            }
            hasNext[rows.length - 1] = Boolean.FALSE;
            when(dataSet.hasNext()).thenReturn(true, hasNext);
            when(dataSet.next()).thenReturn(rows[0], java.util.Arrays.copyOfRange(rows, 1, rows.length));
        }
        return dataSet;
    }

    @Test
    public void testProjectionOrderAndTimeAsOrdinaryColumn() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryResult = dataSet(
                List.of("status", "time", "device", "value"),
                List.of("STRING", "TIMESTAMP", "STRING", "DOUBLE"),
                new RowRecord(999L, List.of(
                        stringField("ok"),
                        timestampField(1_700_000_000_000L),
                        stringField("dev1"),
                        doubleField(21.5D))));
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.DATABASE, "test_db");
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select status, time, device, value from metrics");
        runner.assertValid();
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        assertEquals(1, pool.getSessionCount);
        assertEquals(1, session.closeCount);
        assertEquals(
                List.of("USE \"test_db\"", "select status, time, device, value from metrics"),
                session.statements);
        assertNotNull(writer.schema);
        assertEquals(List.of("status", "time", "device", "value"), writer.schema.getFieldNames());
        assertEquals(RecordFieldType.STRING, writer.schema.getDataType("status").orElseThrow().getFieldType());
        assertEquals(RecordFieldType.TIMESTAMP, writer.schema.getDataType("time").orElseThrow().getFieldType());
        assertEquals(RecordFieldType.STRING, writer.schema.getDataType("device").orElseThrow().getFieldType());
        assertEquals(RecordFieldType.DOUBLE, writer.schema.getDataType("value").orElseThrow().getFieldType());

        assertEquals(1, writer.records.size());
        assertEquals(List.of("status", "time", "device", "value"), writer.fields);
        final Map<String, Object> record = writer.records.get(0);
        assertEquals("ok", record.get("status"));
        assertEquals(new Timestamp(1_700_000_000_000L), record.get("time"));
        assertEquals("dev1", record.get("device"));
        assertEquals(21.5D, record.get("value"));

        final MockFlowFile success = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_SUCCESS).get(0);
        assertEquals("application/test+iotdb", success.getAttribute(QueryIoTDBTableRecord.MIME_TYPE));

        runner.stop();
        assertEquals(1, pool.closeCount);
    }

    @Test
    public void testAggregateQueryWithoutTimeColumn() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryResult = dataSet(
                List.of("count"),
                List.of("INT64"),
                new RowRecord(0L, List.of(longField(5L))));
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select count(*) from metrics");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        assertEquals(List.of("count"), writer.schema.getFieldNames());
        assertEquals(RecordFieldType.LONG, writer.schema.getDataType("count").orElseThrow().getFieldType());
        assertEquals(1, writer.records.size());
        assertEquals(5L, writer.records.get(0).get("count"));
    }

    @Test
    public void testMultipleRowsAreReadInReturnedOrder() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryResult = dataSet(
                List.of("time", "device"),
                List.of("TIMESTAMP", "STRING"),
                new RowRecord(1L, List.of(timestampField(1_700_000_000_000L), stringField("dev1"))),
                new RowRecord(2L, List.of(timestampField(1_700_000_001_000L), stringField("dev2"))));
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select time, device from metrics order by time");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        assertEquals(2, writer.records.size());
        assertEquals(List.of("time", "device"), writer.fields);
        assertEquals(new Timestamp(1_700_000_000_000L), writer.records.get(0).get("time"));
        assertEquals("dev1", writer.records.get(0).get("device"));
        assertEquals(new Timestamp(1_700_000_001_000L), writer.records.get(1).get("time"));
        assertEquals("dev2", writer.records.get(1).get("device"));
    }

    @Test
    public void testQueryFailureRoutesFailureWithMessage() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryFailure = new StatementExecutionException("syntax error in query");
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select bad from metrics");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertEquals("syntax error in query", failed.getAttribute(QueryIoTDBTableRecord.IOTDB_ERROR_MESSAGE));
        assertTrue(writer.records.isEmpty());
    }

    @Test
    public void testConnectionExceptionIsNotMaskedBySessionCloseFailure() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryFailure = new IoTDBConnectionException("original query failure");
        session.closeFailure = new RuntimeException("close failure must not mask original error");
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select * from metrics");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertEquals("original query failure", failed.getAttribute(QueryIoTDBTableRecord.IOTDB_ERROR_MESSAGE));
        assertEquals(1, pool.getSessionCount);
        assertEquals(1, session.closeCount);
    }

    @Test
    public void testUnsupportedColumnTypeRoutesFailure() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryResult = dataSet(
                List.of("payload"),
                List.of("BLOB"),
                new RowRecord(0L, List.of(new Field(TSDataType.BLOB))));
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select payload from metrics");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertTrue(failed.getAttribute(QueryIoTDBTableRecord.IOTDB_ERROR_MESSAGE).contains("BLOB"));
        assertTrue(writer.records.isEmpty());
    }

    @Test
    public void testDatabaseIsOptional() throws Exception {
        final FakeSession session = new FakeSession();
        session.queryResult = dataSet(
                List.of("count"),
                List.of("INT64"),
                new RowRecord(0L, List.of(longField(1L))));
        final FakeSessionPool pool = new FakeSessionPool(session);
        final RecordingWriterFactory writer = new RecordingWriterFactory();

        final TestRunner runner = newRunner(new TestQueryIoTDBTableRecord(pool), writer);
        runner.setProperty(QueryIoTDBTableRecord.QUERY, "select count(*) from metrics");
        runner.assertValid();
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        assertEquals(List.of("select count(*) from metrics"), session.statements);
    }
}
