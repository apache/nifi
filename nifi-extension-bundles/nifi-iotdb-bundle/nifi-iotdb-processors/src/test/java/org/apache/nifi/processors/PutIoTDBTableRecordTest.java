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

import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.nifi.processors.IoTDBTableTestSupport.FakeSession;
import org.apache.nifi.processors.IoTDBTableTestSupport.FakeSessionPool;
import org.apache.nifi.processors.IoTDBTableTestSupport.TabletSnapshot;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.serialization.record.MockRecordParser;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PutIoTDBTableRecordTest {

    private static final String READER_ID = "reader";

    private static final class TestPutIoTDBTableRecord extends PutIoTDBTableRecord {
        private final ITableSessionPool pool;

        private TestPutIoTDBTableRecord(final ITableSessionPool pool) {
            this.pool = pool;
        }

        @Override
        protected ITableSessionPool createSessionPool(
                final String host, final int port, final String username, final String password, final int maxSize) {
            return pool;
        }
    }

    private static TestRunner newRunner(final TestPutIoTDBTableRecord processor, final MockRecordParser parser) throws InitializationException {
        final TestRunner runner = TestRunners.newTestRunner(processor);
        runner.setProperty(AbstractIoTDBTable.IOTDB_HOST, "localhost");
        runner.setProperty(AbstractIoTDBTable.USERNAME, "root");
        runner.setProperty(AbstractIoTDBTable.PASSWORD, "root");
        runner.setProperty(PutIoTDBTableRecord.DATABASE, "test_db");
        runner.setProperty(PutIoTDBTableRecord.TABLE, "metrics");
        runner.addControllerService(READER_ID, parser);
        runner.enableControllerService(parser);
        runner.setProperty(PutIoTDBTableRecord.RECORD_READER_FACTORY, READER_ID);
        return runner;
    }

    private static MockRecordParser parser() {
        final MockRecordParser parser = new MockRecordParser();
        parser.addSchemaField("time", RecordFieldType.TIMESTAMP);
        parser.addSchemaField("device", RecordFieldType.STRING);
        parser.addSchemaField("model", RecordFieldType.STRING);
        parser.addSchemaField("temperature", RecordFieldType.DOUBLE);
        parser.addSchemaField("status", RecordFieldType.INT);
        return parser;
    }

    @Test
    public void testWritesRecordsInBatchesAndReturnsSession() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = parser();
        parser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 21.5D, 1);
        parser.addRecord(new Timestamp(1_700_000_001_000L), "dev1", "m1", 22.5D, 2);
        parser.addRecord(new Timestamp(1_700_000_002_000L), "dev2", "m2", 23.5D, 3);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TIME_FIELD, "time");
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.setProperty(PutIoTDBTableRecord.ATTRIBUTE_FIELDS, "model");
        runner.setProperty(PutIoTDBTableRecord.BATCH_SIZE, "2");
        runner.assertValid();
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        assertEquals(1, pool.getSessionCount);
        assertEquals(1, session.closeCount);
        assertEquals(List.of("USE \"test_db\""), session.statements);
        assertFalse(session.statements.stream().anyMatch(sql -> sql.toUpperCase().contains("CREATE") || sql.toUpperCase().contains("DROP") || sql.toUpperCase().contains("ALTER")));

        assertEquals(2, session.insertedTablets.size());
        final TabletSnapshot first = session.insertedTablets.get(0);
        assertEquals("metrics", first.tableName);
        assertEquals(2, first.maxRowNumber);
        assertEquals(List.of("device", "model", "temperature", "status"), first.columnNames);
        assertEquals(List.of(TSDataType.STRING, TSDataType.STRING, TSDataType.DOUBLE, TSDataType.INT32), first.dataTypes);
        assertEquals(
                List.of(ColumnCategory.TAG, ColumnCategory.ATTRIBUTE, ColumnCategory.FIELD, ColumnCategory.FIELD),
                first.categories);
        assertEquals(List.of(1_700_000_000_000L, 1_700_000_001_000L), first.timestamps);
        assertEquals(List.of("dev1", "m1", 21.5D, 1), first.rows.get(0));
        assertEquals(List.of("dev1", "m1", 22.5D, 2), first.rows.get(1));

        final TabletSnapshot second = session.insertedTablets.get(1);
        assertEquals(1, second.timestamps.size());
        assertEquals(List.of(1_700_000_002_000L), second.timestamps);
        assertEquals(List.of("dev2", "m2", 23.5D, 3), second.rows.get(0));

        runner.stop();
        assertEquals(1, pool.closeCount);
    }

    @Test
    public void testEachFlowFileBorrowsAndReturnsSession() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = parser();
        parser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 21.5D, 1);
        parser.addRecord(new Timestamp(1_700_000_001_000L), "dev1", "m1", 22.5D, 2);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TIME_FIELD, "time");
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.setProperty(PutIoTDBTableRecord.ATTRIBUTE_FIELDS, "model");
        runner.setProperty(PutIoTDBTableRecord.BATCH_SIZE, "2");
        runner.enqueue("first");
        runner.enqueue("second");
        runner.run(2);

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 2);
        assertEquals(2, pool.getSessionCount);
        assertEquals(2, session.closeCount);
    }

    @Test
    public void testInvalidTimeFieldTypeRoutesFailureWithoutBorrowingSession() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = new MockRecordParser();
        parser.addSchemaField("time", RecordFieldType.STRING);
        parser.addSchemaField("device", RecordFieldType.STRING);
        parser.addSchemaField("temperature", RecordFieldType.DOUBLE);
        parser.addRecord("not-a-timestamp", "dev1", 21.5D);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertTrue(failed.getAttribute(PutIoTDBTableRecord.IOTDB_ERROR_MESSAGE).contains("time"));
        assertEquals(0, pool.getSessionCount);
        assertTrue(session.insertedTablets.isEmpty());
    }

    @Test
    public void testNonStringTagRoutesFailureWithoutBorrowingSession() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = new MockRecordParser();
        parser.addSchemaField("time", RecordFieldType.TIMESTAMP);
        parser.addSchemaField("device", RecordFieldType.INT);
        parser.addSchemaField("temperature", RecordFieldType.DOUBLE);
        parser.addRecord(new Timestamp(1_700_000_000_000L), 1, 21.5D);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertTrue(failed.getAttribute(PutIoTDBTableRecord.IOTDB_ERROR_MESSAGE).contains("device"));
        assertEquals(0, pool.getSessionCount);
    }

    @Test
    public void testNullTagRoutesFailure() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = parser();
        parser.addRecord(new Timestamp(1_700_000_000_000L), null, "m1", 21.5D, 1);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.setProperty(PutIoTDBTableRecord.ATTRIBUTE_FIELDS, "model");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertTrue(failed.getAttribute(PutIoTDBTableRecord.IOTDB_ERROR_MESSAGE).contains("device"));
        assertTrue(session.insertedTablets.isEmpty());
    }

    @Test
    public void testConversionFailureRoutesFailure() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = parser();
        parser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 21.5D, "not-an-int");

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.setProperty(PutIoTDBTableRecord.ATTRIBUTE_FIELDS, "model");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertTrue(failed.getAttribute(PutIoTDBTableRecord.IOTDB_ERROR_MESSAGE).contains("status"));
        assertTrue(session.insertedTablets.isEmpty());
    }

    @Test
    public void testConnectionExceptionIsNotMaskedBySessionCloseFailure() throws Exception {
        final FakeSession session = new FakeSession();
        session.insertFailure = new IoTDBConnectionException("original insert failure");
        session.closeFailure = new RuntimeException("close failure must not mask original error");
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = parser();
        parser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 21.5D, 1);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.setProperty(PutIoTDBTableRecord.ATTRIBUTE_FIELDS, "model");
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_FAILURE, 1);
        final MockFlowFile failed = runner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_FAILURE).get(0);
        assertEquals("original insert failure", failed.getAttribute(PutIoTDBTableRecord.IOTDB_ERROR_MESSAGE));
        assertEquals(1, pool.getSessionCount);
    }

    @Test
    public void testPropertyDefaults() throws Exception {
        final FakeSession session = new FakeSession();
        final FakeSessionPool pool = new FakeSessionPool(session);
        final MockRecordParser parser = new MockRecordParser();
        parser.addSchemaField("time", RecordFieldType.TIMESTAMP);
        parser.addSchemaField("value", RecordFieldType.DOUBLE);
        parser.addRecord(new Timestamp(1_700_000_000_000L), 1.5D);

        final TestRunner runner = newRunner(new TestPutIoTDBTableRecord(pool), parser);
        runner.assertValid();
        runner.enqueue("ignored");
        runner.run();

        runner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        assertEquals(1, session.insertedTablets.size());
        final TabletSnapshot snapshot = session.insertedTablets.get(0);
        assertEquals(List.of("value"), snapshot.columnNames);
        assertEquals(1024, snapshot.maxRowNumber);
        assertEquals(1_700_000_000_000L, snapshot.timestamps.get(0));
    }
}
