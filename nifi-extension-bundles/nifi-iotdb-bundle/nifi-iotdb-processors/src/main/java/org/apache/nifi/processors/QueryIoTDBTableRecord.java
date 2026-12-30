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
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.SupportsBatching;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.serialization.RecordSetWriter;
import org.apache.nifi.serialization.RecordSetWriterFactory;
import org.apache.nifi.serialization.SimpleRecordSchema;
import org.apache.nifi.serialization.record.MapRecord;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordField;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.utils.Binary;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@SupportsBatching
@Tags({"IoT", "Timeseries", "IoTDB", "Table"})
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@CapabilityDescription("Query Apache IoTDB using the table model and write the results as Records. "
        + "The Record schema is created from the returned column names and types in result order; TIME is treated as a regular result column.")
@WritesAttributes({
        @WritesAttribute(attribute = QueryIoTDBTableRecord.IOTDB_ERROR_MESSAGE, description = "Error message written on query failures"),
        @WritesAttribute(attribute = QueryIoTDBTableRecord.MIME_TYPE, description = "Content Type based on configured Record Set Writer")
})
public class QueryIoTDBTableRecord extends AbstractIoTDBTable {

    public static final String IOTDB_ERROR_MESSAGE = "iotdb.error.message";

    public static final String MIME_TYPE = "mime.type";

    public static final PropertyDescriptor DATABASE = new PropertyDescriptor.Builder()
            .name("Database")
            .description("Apache IoTDB database in which to execute the query. When set, the database is selected on the session before executing the query.")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(false)
            .build();

    public static final PropertyDescriptor QUERY = new PropertyDescriptor.Builder()
            .name("Query")
            .description("IoTDB table model query to be executed")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .build();

    public static final PropertyDescriptor FETCH_SIZE = new PropertyDescriptor.Builder()
            .name("Fetch Size")
            .description("Maximum number of results to return in a single chunk. Configuring 1 or more enables result set chunking")
            .defaultValue(String.valueOf(10_000))
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.createLongValidator(0, 100_000, true))
            .required(true)
            .build();

    public static final PropertyDescriptor RECORD_WRITER_FACTORY = new PropertyDescriptor.Builder()
            .name("Record Writer")
            .description("Service for writing IoTDB table query results as records")
            .identifiesControllerService(RecordSetWriterFactory.class)
            .required(true)
            .build();

    @Override
    public final List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        final List<PropertyDescriptor> propertyDescriptors = new ArrayList<>(super.getSupportedPropertyDescriptors());
        propertyDescriptors.add(DATABASE);
        propertyDescriptors.add(QUERY);
        propertyDescriptors.add(FETCH_SIZE);
        propertyDescriptors.add(RECORD_WRITER_FACTORY);
        return Collections.unmodifiableList(propertyDescriptors);
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final String database = context.getProperty(DATABASE).evaluateAttributeExpressions(flowFile).getValue();
        final String query = context.getProperty(QUERY).evaluateAttributeExpressions(flowFile).getValue();
        final int fetchSize = context.getProperty(FETCH_SIZE).evaluateAttributeExpressions(flowFile).asInteger();
        final RecordSetWriterFactory recordSetWriterFactory = context.getProperty(RECORD_WRITER_FACTORY).asControllerService(RecordSetWriterFactory.class);

        try {
            final String mimeType;
            try (ITableSession tableSession = getSessionPool().getSession()) {
                useDatabase(tableSession, database);
                try (SessionDataSet sessionDataSet = tableSession.executeQueryStatement(query)) {
                    sessionDataSet.setFetchSize(fetchSize);
                    final RecordSchema recordSchema = getRecordSchema(sessionDataSet.getColumnNames(), sessionDataSet.getColumnTypes());
                    try (OutputStream outputStream = session.write(flowFile)) {
                        final RecordSetWriter recordSetWriter = recordSetWriterFactory.createWriter(getLogger(), recordSchema, outputStream, flowFile);
                        while (sessionDataSet.hasNext()) {
                            final RowRecord rowRecord = sessionDataSet.next();
                            final Record record = getRecord(recordSchema, rowRecord);
                            recordSetWriter.write(record);
                        }
                        recordSetWriter.close();
                        mimeType = recordSetWriter.getMimeType();
                    }
                }
            }
            flowFile = session.putAttribute(flowFile, MIME_TYPE, mimeType);
            session.transfer(flowFile, REL_SUCCESS);
        } catch (final Exception e) {
            flowFile = session.putAttribute(flowFile, IOTDB_ERROR_MESSAGE, errorMessage(e));
            getLogger().error("IoTDB table query failed {}", flowFile, e);
            session.transfer(flowFile, REL_FAILURE);
        }
    }

    static RecordSchema getRecordSchema(final List<String> columnNames, final List<String> columnTypes) {
        if (columnNames.size() != columnTypes.size()) {
            throw new IllegalArgumentException(String.format(
                    "IoTDB query returned %d column names and %d column types", columnNames.size(), columnTypes.size()));
        }
        final List<RecordField> recordFields = new ArrayList<>(columnNames.size());
        for (int i = 0; i < columnNames.size(); i++) {
            final String columnName = columnNames.get(i);
            final String columnType = columnTypes.get(i);
            final RecordFieldType recordFieldType = getRecordFieldType(columnType);
            recordFields.add(new RecordField(columnName, recordFieldType.getDataType()));
        }
        return new SimpleRecordSchema(recordFields);
    }

    static Record getRecord(final RecordSchema schema, final RowRecord rowRecord) {
        final List<String> fieldNames = schema.getFieldNames();
        final List<Field> rowFields = rowRecord.getFields();
        final Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < fieldNames.size(); i++) {
            final Field rowField = i < rowFields.size() ? rowFields.get(i) : null;
            row.put(fieldNames.get(i), getFieldValue(rowField));
        }
        return new MapRecord(schema, row);
    }

    private static RecordFieldType getRecordFieldType(final String columnType) {
        if (columnType == null) {
            throw new IllegalArgumentException("IoTDB query returned a column with no type");
        }
        return switch (columnType.toUpperCase(Locale.ROOT)) {
            case "BOOLEAN" -> RecordFieldType.BOOLEAN;
            case "INT32" -> RecordFieldType.INT;
            case "INT64" -> RecordFieldType.LONG;
            case "FLOAT" -> RecordFieldType.FLOAT;
            case "DOUBLE" -> RecordFieldType.DOUBLE;
            case "TEXT", "STRING" -> RecordFieldType.STRING;
            case "TIMESTAMP" -> RecordFieldType.TIMESTAMP;
            case "DATE" -> RecordFieldType.DATE;
            default -> throw new IllegalArgumentException(String.format("Unsupported IoTDB column type [%s]", columnType));
        };
    }

    private static Object getFieldValue(final Field field) {
        if (field == null || field.getDataType() == null) {
            return null;
        }
        final TSDataType dataType = field.getDataType();
        return switch (dataType) {
            case BOOLEAN -> field.getBoolV();
            case INT32 -> field.getIntV();
            case INT64 -> field.getLongV();
            case FLOAT -> field.getFloatV();
            case DOUBLE -> field.getDoubleV();
            case TIMESTAMP -> new Timestamp(field.getLongV());
            case DATE -> Date.valueOf(field.getDateV());
            case TEXT, STRING -> {
                final Binary binary = field.getBinaryV();
                yield binary == null ? null : binary.getStringValue(StandardCharsets.UTF_8);
            }
            default -> throw new IllegalArgumentException(String.format("Unsupported IoTDB data type [%s]", dataType));
        };
    }

    private static String errorMessage(final Exception e) {
        return e.getMessage() == null ? e.toString() : e.getMessage();
    }
}
