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
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.nifi.annotation.behavior.InputRequirement;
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
import org.apache.nifi.processors.model.TableWriteMapping;
import org.apache.nifi.serialization.MalformedRecordException;
import org.apache.nifi.serialization.RecordReader;
import org.apache.nifi.serialization.RecordReaderFactory;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.tsfile.write.record.Tablet;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

@Tags({"IoT", "Timeseries", "IoTDB", "Table"})
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@CapabilityDescription("Read input FlowFile Records and write them to an existing Apache IoTDB table using the table model. "
        + "Columns are mapped by name, with Time Field written as TIME, Tag Fields as TAG, Attribute Fields as ATTRIBUTE, "
        + "and all other fields as FIELD. The database and table must already exist; DDL is never executed.")
@WritesAttributes({
        @WritesAttribute(attribute = PutIoTDBTableRecord.IOTDB_ERROR_MESSAGE, description = "Error message written on write failures")
})
public class PutIoTDBTableRecord extends AbstractIoTDBTable {

    public static final String IOTDB_ERROR_MESSAGE = "iotdb.error.message";

    static final PropertyDescriptor DATABASE = new PropertyDescriptor.Builder()
            .name("Database")
            .description("Apache IoTDB database containing the target table. The database must already exist.")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(true)
            .build();

    static final PropertyDescriptor TABLE = new PropertyDescriptor.Builder()
            .name("Table")
            .description("Apache IoTDB table to write records into. The table must already exist.")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .required(true)
            .build();

    static final PropertyDescriptor TIME_FIELD = new PropertyDescriptor.Builder()
            .name("Time Field")
            .description("Record field containing the TIME value. The field must be a time type (TIMESTAMP, TIME, DATE, or LONG epoch milliseconds).")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_BLANK_VALIDATOR)
            .defaultValue("time")
            .required(true)
            .build();

    static final PropertyDescriptor TAG_FIELDS = new PropertyDescriptor.Builder()
            .name("Tag Fields")
            .description("Comma-separated Record field names mapped to IoTDB TAG columns. TAG fields must be STRING fields and values must not be null or empty.")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.createListValidator(true, true, StandardValidators.NON_EMPTY_VALIDATOR))
            .required(false)
            .build();

    static final PropertyDescriptor ATTRIBUTE_FIELDS = new PropertyDescriptor.Builder()
            .name("Attribute Fields")
            .description("Comma-separated Record field names mapped to IoTDB ATTRIBUTE columns. ATTRIBUTE fields must be STRING fields.")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.createListValidator(true, true, StandardValidators.NON_EMPTY_VALIDATOR))
            .required(false)
            .build();

    static final PropertyDescriptor BATCH_SIZE = new PropertyDescriptor.Builder()
            .name("Batch Size")
            .description("Maximum number of records written in each IoTDB Tablet")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.POSITIVE_INTEGER_VALIDATOR)
            .defaultValue("1024")
            .required(true)
            .build();

    static final PropertyDescriptor RECORD_READER_FACTORY = new PropertyDescriptor.Builder()
            .name("Record Reader")
            .description("Record Reader used for parsing the incoming FlowFiles and determining the schema")
            .identifiesControllerService(RecordReaderFactory.class)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .required(true)
            .build();

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        final List<PropertyDescriptor> propertyDescriptors = new ArrayList<>(super.getSupportedPropertyDescriptors());
        propertyDescriptors.add(DATABASE);
        propertyDescriptors.add(TABLE);
        propertyDescriptors.add(TIME_FIELD);
        propertyDescriptors.add(TAG_FIELDS);
        propertyDescriptors.add(ATTRIBUTE_FIELDS);
        propertyDescriptors.add(BATCH_SIZE);
        propertyDescriptors.add(RECORD_READER_FACTORY);
        return Collections.unmodifiableList(propertyDescriptors);
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession processSession) throws ProcessException {
        FlowFile flowFile = processSession.get();
        if (flowFile == null) {
            return;
        }

        final String database = context.getProperty(DATABASE).evaluateAttributeExpressions(flowFile).getValue();
        final String tableProperty = context.getProperty(TABLE).evaluateAttributeExpressions(flowFile).getValue();
        final String timeField = context.getProperty(TIME_FIELD).evaluateAttributeExpressions(flowFile).getValue();
        final String tagFieldsValue = context.getProperty(TAG_FIELDS).evaluateAttributeExpressions(flowFile).getValue();
        final String attributeFieldsValue = context.getProperty(ATTRIBUTE_FIELDS).evaluateAttributeExpressions(flowFile).getValue();
        final int batchSize = context.getProperty(BATCH_SIZE).evaluateAttributeExpressions(flowFile).asInteger();
        final RecordReaderFactory recordReaderFactory = context.getProperty(RECORD_READER_FACTORY).asControllerService(RecordReaderFactory.class);

        try {
            final String tableName = tableProperty == null ? "" : tableProperty.trim();
            if (tableName.isEmpty()) {
                throw new IllegalArgumentException("Table must not be blank");
            }
            try (InputStream inputStream = processSession.read(flowFile);
                 RecordReader recordReader = recordReaderFactory.createRecordReader(flowFile, inputStream, getLogger())) {
                final RecordSchema recordSchema = recordReader.getSchema();
                final TableWriteMapping mapping = TableWriteMapping.from(
                        recordSchema, timeField, parseFieldNames(tagFieldsValue), parseFieldNames(attributeFieldsValue));

                try (ITableSession tableSession = getSessionPool().getSession()) {
                    useDatabase(tableSession, database);
                    writeRecords(tableSession, mapping, tableName, batchSize, recordReader);
                }
            }
        } catch (final Exception e) {
            flowFile = processSession.putAttribute(flowFile, IOTDB_ERROR_MESSAGE, errorMessage(e));
            getLogger().error("Failed to write records to IoTDB table [{}]", tableProperty, e);
            processSession.transfer(flowFile, REL_FAILURE);
            return;
        }
        processSession.getProvenanceReporter().send(flowFile, getTransitUri());
        processSession.transfer(flowFile, REL_SUCCESS);
    }

    private void writeRecords(
            final ITableSession tableSession,
            final TableWriteMapping mapping,
            final String tableName,
            final int batchSize,
            final RecordReader recordReader) throws IOException, MalformedRecordException, IoTDBConnectionException, StatementExecutionException {
        final Tablet tablet = mapping.createTablet(tableName, batchSize);
        Record record;
        while ((record = recordReader.nextRecord()) != null) {
            final int rowIndex = tablet.getRowSize();
            tablet.addTimestamp(rowIndex, mapping.getTimestamp(record));
            mapping.addValues(tablet, record, rowIndex);
            if (tablet.getRowSize() >= batchSize) {
                tableSession.insert(tablet);
                tablet.reset();
            }
        }
        if (tablet.getRowSize() > 0) {
            tableSession.insert(tablet);
        }
    }

    private static List<String> parseFieldNames(final String value) {
        if (value == null || value.isBlank()) {
            return List.of();
        }
        return Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(name -> !name.isEmpty())
                .toList();
    }

    private static String errorMessage(final Exception e) {
        return e.getMessage() == null ? e.toString() : e.getMessage();
    }
}
