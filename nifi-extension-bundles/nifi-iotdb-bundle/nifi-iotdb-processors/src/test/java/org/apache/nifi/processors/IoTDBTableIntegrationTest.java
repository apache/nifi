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
import org.apache.iotdb.session.pool.TableSessionPoolBuilder;
import org.apache.nifi.processors.IoTDBTableTestSupport.RecordingWriterFactory;
import org.apache.nifi.serialization.record.MockRecordParser;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@EnabledIfEnvironmentVariable(named = "IOTDB_IT_ENDPOINT", matches = ".+")
public class IoTDBTableIntegrationTest {

    private static final String WRITER_ID = "writer";
    private static final String READER_ID = "reader";

    private String host;
    private int port;
    private String endpoint;
    private String database;

    @BeforeEach
    public void setUp() throws Exception {
        endpoint = System.getenv("IOTDB_IT_ENDPOINT");
        final int separator = endpoint.lastIndexOf(':');
        host = separator > 0 ? endpoint.substring(0, separator) : endpoint;
        port = separator > 0 ? Integer.parseInt(endpoint.substring(separator + 1)) : 6667;
        database = "nifi_it_" + System.nanoTime();
        execute(
                "create database " + database,
                "use " + database,
                "create table metrics (time TIMESTAMP TIME, device STRING TAG, model STRING ATTRIBUTE, "
                        + "temperature DOUBLE FIELD, status INT32 FIELD, note STRING FIELD)");
    }

    @AfterEach
    public void tearDown() throws Exception {
        execute("drop database " + database);
    }

    private void execute(final String... statements) throws Exception {
        final ITableSessionPool pool = new TableSessionPoolBuilder()
                .nodeUrls(List.of(endpoint))
                .user("root")
                .password("root")
                .maxSize(1)
                .build();
        try (ITableSession session = pool.getSession()) {
            for (final String statement : statements) {
                session.executeNonQueryStatement(statement);
            }
        } finally {
            pool.close();
        }
    }

    private List<List<Object>> query(final String sql) throws Exception {
        final ITableSessionPool pool = new TableSessionPoolBuilder()
                .nodeUrls(List.of(endpoint))
                .user("root")
                .password("root")
                .maxSize(1)
                .build();
        final List<List<Object>> rows = new ArrayList<>();
        try (ITableSession session = pool.getSession()) {
            session.executeNonQueryStatement("use " + database);
            try (SessionDataSet dataSet = session.executeQueryStatement(sql)) {
                while (dataSet.hasNext()) {
                    final RowRecord rowRecord = dataSet.next();
                    final List<Object> row = new ArrayList<>();
                    for (final Field field : rowRecord.getFields()) {
                        if (field == null || field.getDataType() == null) {
                            row.add(null);
                        } else {
                            final Object value = field.getObjectValue(field.getDataType());
                            row.add(value instanceof final org.apache.tsfile.utils.Binary binary
                                    ? binary.getStringValue(java.nio.charset.StandardCharsets.UTF_8) : value);
                        }
                    }
                    rows.add(row);
                }
            }
        } finally {
            pool.close();
        }
        return rows;
    }

    private MockRecordParser parser() {
        final MockRecordParser parser = new MockRecordParser();
        parser.addSchemaField("time", RecordFieldType.TIMESTAMP);
        parser.addSchemaField("device", RecordFieldType.STRING);
        parser.addSchemaField("model", RecordFieldType.STRING);
        parser.addSchemaField("temperature", RecordFieldType.DOUBLE);
        parser.addSchemaField("status", RecordFieldType.INT);
        parser.addSchemaField("note", RecordFieldType.STRING);
        return parser;
    }

    private PutIoTDBTableRecord putProcessor() {
        return new PutIoTDBTableRecord() {
            @Override
            protected ITableSessionPool createSessionPool(
                    final String poolHost, final int poolPort, final String username, final String password, final int maxSize) {
                return new TableSessionPoolBuilder()
                        .nodeUrls(List.of(endpoint))
                        .user(username)
                        .password(password)
                        .maxSize(maxSize)
                        .build();
            }
        };
    }

    private QueryIoTDBTableRecord queryProcessor() {
        return new QueryIoTDBTableRecord() {
            @Override
            protected ITableSessionPool createSessionPool(
                    final String poolHost, final int poolPort, final String username, final String password, final int maxSize) {
                return new TableSessionPoolBuilder()
                        .nodeUrls(List.of(endpoint))
                        .user(username)
                        .password(password)
                        .maxSize(maxSize)
                        .build();
            }
        };
    }

    private TestRunner putRunner(final MockRecordParser parser) throws Exception {
        final TestRunner runner = TestRunners.newTestRunner(putProcessor());
        runner.setProperty(AbstractIoTDBTable.IOTDB_HOST, host);
        runner.setProperty(AbstractIoTDBTable.IOTDB_PORT, String.valueOf(port));
        runner.setProperty(AbstractIoTDBTable.USERNAME, "root");
        runner.setProperty(AbstractIoTDBTable.PASSWORD, "root");
        runner.setProperty(PutIoTDBTableRecord.DATABASE, database);
        runner.setProperty(PutIoTDBTableRecord.TABLE, "metrics");
        runner.setProperty(PutIoTDBTableRecord.TIME_FIELD, "time");
        runner.setProperty(PutIoTDBTableRecord.TAG_FIELDS, "device");
        runner.setProperty(PutIoTDBTableRecord.ATTRIBUTE_FIELDS, "model");
        runner.setProperty(PutIoTDBTableRecord.BATCH_SIZE, "2");
        runner.addControllerService(READER_ID, parser);
        runner.enableControllerService(parser);
        runner.setProperty(PutIoTDBTableRecord.RECORD_READER_FACTORY, READER_ID);
        return runner;
    }

    @Test
    public void testPutAndProjectedQueryAndAggregate() throws Exception {
        final MockRecordParser parser = parser();
        parser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 21.5D, 1, "note-1");
        parser.addRecord(new Timestamp(1_700_000_001_000L), "dev1", "m1", 22.5D, 2, null);
        parser.addRecord(new Timestamp(1_700_000_002_000L), "dev2", "m2", 23.5D, 3, "note-3");
        final TestRunner putRunner = putRunner(parser);
        putRunner.assertValid();
        putRunner.enqueue("ignored");
        putRunner.run();
        putRunner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        putRunner.stop();

        assertEquals(List.of(
                Arrays.asList(1, 1_700_000_000_000L, "dev1", 21.5D, "m1", "note-1"),
                Arrays.asList(2, 1_700_000_001_000L, "dev1", 22.5D, "m1", null),
                Arrays.asList(3, 1_700_000_002_000L, "dev2", 23.5D, "m2", "note-3")),
                query("select status, time, device, temperature, model, note from metrics order by time"));

        final RecordingWriterFactory writer = new RecordingWriterFactory();
        final TestRunner queryRunner = TestRunners.newTestRunner(queryProcessor());
        queryRunner.setProperty(AbstractIoTDBTable.IOTDB_HOST, host);
        queryRunner.setProperty(AbstractIoTDBTable.IOTDB_PORT, String.valueOf(port));
        queryRunner.setProperty(AbstractIoTDBTable.USERNAME, "root");
        queryRunner.setProperty(AbstractIoTDBTable.PASSWORD, "root");
        queryRunner.setProperty(QueryIoTDBTableRecord.DATABASE, database);
        queryRunner.setProperty(QueryIoTDBTableRecord.QUERY,
                "select status, time, device, temperature from metrics order by time");
        queryRunner.addControllerService(WRITER_ID, writer);
        queryRunner.enableControllerService(writer);
        queryRunner.setProperty(QueryIoTDBTableRecord.RECORD_WRITER_FACTORY, WRITER_ID);
        queryRunner.assertValid();
        queryRunner.enqueue("ignored");
        queryRunner.run();
        queryRunner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        queryRunner.stop();

        assertEquals(List.of("status", "time", "device", "temperature"), writer.schema.getFieldNames());
        assertEquals(RecordFieldType.INT, writer.schema.getDataType("status").orElseThrow().getFieldType());
        assertEquals(RecordFieldType.TIMESTAMP, writer.schema.getDataType("time").orElseThrow().getFieldType());
        assertEquals(RecordFieldType.STRING, writer.schema.getDataType("device").orElseThrow().getFieldType());
        assertEquals(RecordFieldType.DOUBLE, writer.schema.getDataType("temperature").orElseThrow().getFieldType());
        assertEquals(3, writer.records.size());
        final Map<String, Object> first = writer.records.get(0);
        assertEquals(1, first.get("status"));
        assertEquals(new Timestamp(1_700_000_000_000L), first.get("time"));
        assertEquals("dev1", first.get("device"));
        assertEquals(21.5D, first.get("temperature"));
        final MockFlowFile success = queryRunner.getFlowFilesForRelationship(AbstractIoTDBTable.REL_SUCCESS).get(0);
        assertEquals("application/test+iotdb", success.getAttribute(QueryIoTDBTableRecord.MIME_TYPE));

        final RecordingWriterFactory aggregateWriter = new RecordingWriterFactory();
        final TestRunner aggregateRunner = TestRunners.newTestRunner(queryProcessor());
        aggregateRunner.setProperty(AbstractIoTDBTable.IOTDB_HOST, host);
        aggregateRunner.setProperty(AbstractIoTDBTable.IOTDB_PORT, String.valueOf(port));
        aggregateRunner.setProperty(AbstractIoTDBTable.USERNAME, "root");
        aggregateRunner.setProperty(AbstractIoTDBTable.PASSWORD, "root");
        aggregateRunner.setProperty(QueryIoTDBTableRecord.DATABASE, database);
        aggregateRunner.setProperty(QueryIoTDBTableRecord.QUERY, "select count(*) from metrics");
        aggregateRunner.addControllerService(WRITER_ID, aggregateWriter);
        aggregateRunner.enableControllerService(aggregateWriter);
        aggregateRunner.setProperty(QueryIoTDBTableRecord.RECORD_WRITER_FACTORY, WRITER_ID);
        aggregateRunner.enqueue("ignored");
        aggregateRunner.run();
        aggregateRunner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        aggregateRunner.stop();

        assertEquals(1, aggregateWriter.schema.getFieldCount());
        assertEquals(RecordFieldType.LONG, aggregateWriter.schema.getDataTypes().get(0).getFieldType());
        assertEquals(3L, aggregateWriter.records.get(0).values().iterator().next());
    }

    @Test
    public void testReplaySameTagAndTimeUsesIoTDBOverwriteSemantics() throws Exception {
        final MockRecordParser firstParser = parser();
        firstParser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 21.5D, 1, "first");
        final TestRunner firstRunner = putRunner(firstParser);
        firstRunner.enqueue("first");
        firstRunner.run();
        firstRunner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        firstRunner.stop();

        final MockRecordParser secondParser = parser();
        secondParser.addRecord(new Timestamp(1_700_000_000_000L), "dev1", "m1", 99.5D, 2, "second");
        final TestRunner secondRunner = putRunner(secondParser);
        secondRunner.enqueue("second");
        secondRunner.run();
        secondRunner.assertAllFlowFilesTransferred(AbstractIoTDBTable.REL_SUCCESS, 1);
        secondRunner.stop();

        final List<List<Object>> rows = query("select temperature, status, note from metrics");
        assertEquals(1, rows.size());
        assertEquals(List.of(99.5D, 2, "second"), rows.get(0));
    }
}
