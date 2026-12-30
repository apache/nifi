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

import org.apache.nifi.processors.model.TableColumn;
import org.apache.nifi.processors.model.TableWriteMapping;
import org.apache.nifi.serialization.SimpleRecordSchema;
import org.apache.nifi.serialization.record.MapRecord;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordField;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.record.Tablet;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TableWriteMappingTest {

    private static RecordField field(final String name, final RecordFieldType type) {
        return new RecordField(name, type.getDataType());
    }

    private static RecordSchema schema(final RecordField... fields) {
        return new SimpleRecordSchema(Arrays.asList(fields));
    }

    private static Map<String, Object> values(final Object... entries) {
        final Map<String, Object> values = new LinkedHashMap<>();
        for (int i = 0; i < entries.length; i += 2) {
            values.put((String) entries[i], entries[i + 1]);
        }
        return values;
    }

    @Test
    public void testColumnsAreMappedByCategory() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.STRING),
                field("model", RecordFieldType.STRING),
                field("temperature", RecordFieldType.DOUBLE),
                field("status", RecordFieldType.INT));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", List.of("device"), List.of("model"));

        assertEquals("time", mapping.getTimeField());
        final List<TableColumn> columns = mapping.getColumns();
        assertEquals(List.of("device", "model", "temperature", "status"), columns.stream().map(TableColumn::getName).toList());
        assertEquals(
                List.of(ColumnCategory.TAG, ColumnCategory.ATTRIBUTE, ColumnCategory.FIELD, ColumnCategory.FIELD),
                columns.stream().map(TableColumn::getCategory).toList());
        assertEquals(
                List.of(TSDataType.STRING, TSDataType.STRING, TSDataType.DOUBLE, TSDataType.INT32),
                columns.stream().map(TableColumn::getDataType).toList());
    }

    @Test
    public void testTabletColumnsAndValues() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.STRING),
                field("model", RecordFieldType.STRING),
                field("temperature", RecordFieldType.DOUBLE),
                field("status", RecordFieldType.INT),
                field("day", RecordFieldType.DATE),
                field("active", RecordFieldType.BOOLEAN));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", List.of("device"), List.of("model"));
        final Tablet tablet = mapping.createTablet("metrics", 2);

        assertEquals("metrics", tablet.getTableName());
        assertEquals(2, tablet.getMaxRowNumber());
        assertEquals(
                List.of("device", "model", "temperature", "status", "day", "active"),
                tablet.getSchemas().stream().map(schemaItem -> schemaItem.getMeasurementName()).toList());
        assertEquals(
                List.of(ColumnCategory.TAG, ColumnCategory.ATTRIBUTE, ColumnCategory.FIELD,
                        ColumnCategory.FIELD, ColumnCategory.FIELD, ColumnCategory.FIELD),
                tablet.getColumnTypes());

        final Record record = new MapRecord(schema, values(
                "time", new Timestamp(1_700_000_000_000L),
                "device", "device-1",
                "model", "model-1",
                "temperature", 21.5D,
                "status", 7,
                "day", LocalDate.of(2024, 1, 2),
                "active", true));

        final int rowIndex = tablet.getRowSize();
        tablet.addTimestamp(rowIndex, mapping.getTimestamp(record));
        mapping.addValues(tablet, record, rowIndex);

        assertEquals(1, tablet.getRowSize());
        assertEquals(1_700_000_000_000L, tablet.getTimestamp(0));
        assertEquals("device-1", ((Binary) tablet.getValue(0, 0)).getStringValue(StandardCharsets.UTF_8));
        assertEquals("model-1", ((Binary) tablet.getValue(0, 1)).getStringValue(StandardCharsets.UTF_8));
        assertEquals(21.5D, tablet.getValue(0, 2));
        assertEquals(7, tablet.getValue(0, 3));
        assertEquals(LocalDate.of(2024, 1, 2), tablet.getValue(0, 4));
        assertEquals(true, tablet.getValue(0, 5));
    }

    @Test
    public void testLongTimeAndStringConversion() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.LONG),
                field("device", RecordFieldType.STRING),
                field("count", RecordFieldType.LONG),
                field("ratio", RecordFieldType.FLOAT),
                field("active", RecordFieldType.BOOLEAN));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", List.of("device"), List.of());
        final Tablet tablet = mapping.createTablet("metrics", 2);
        final Record record = new MapRecord(schema, values(
                "time", 1_700_000_000_000L,
                "device", "device-1",
                "count", "42",
                "ratio", "1.5",
                "active", "true"));

        final int rowIndex = tablet.getRowSize();
        tablet.addTimestamp(rowIndex, mapping.getTimestamp(record));
        mapping.addValues(tablet, record, rowIndex);

        assertEquals(42L, tablet.getValue(0, 1));
        assertEquals(1.5F, tablet.getValue(0, 2));
        assertEquals(true, tablet.getValue(0, 3));
    }

    @Test
    public void testNullAttributeAndFieldAreAllowed() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.STRING),
                field("model", RecordFieldType.STRING),
                field("temperature", RecordFieldType.DOUBLE));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", List.of("device"), List.of("model"));
        final Tablet tablet = mapping.createTablet("metrics", 2);
        final Record record = new MapRecord(schema, values(
                "time", 1_700_000_000_000L,
                "device", "device-1",
                "model", null,
                "temperature", null));

        final int rowIndex = tablet.getRowSize();
        tablet.addTimestamp(rowIndex, mapping.getTimestamp(record));
        mapping.addValues(tablet, record, rowIndex);

        assertTrue(tablet.isNull(0, 1));
        assertTrue(tablet.isNull(0, 2));
    }

    @Test
    public void testInvalidTimeField() {
        final RecordSchema missingTime = schema(field("device", RecordFieldType.STRING));
        final IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(missingTime, "time", List.of(), List.of()));
        assertTrue(missing.getMessage().contains("time"));

        final RecordSchema stringTime = schema(
                field("time", RecordFieldType.STRING),
                field("value", RecordFieldType.INT));
        final IllegalArgumentException wrongType = assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(stringTime, "time", List.of(), List.of()));
        assertTrue(wrongType.getMessage().contains("TIMESTAMP"));
        assertTrue(wrongType.getMessage().contains("STRING"));
    }

    @Test
    public void testTagAndAttributeMustBeStrings() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.INT),
                field("model", RecordFieldType.LONG),
                field("value", RecordFieldType.DOUBLE));

        final IllegalArgumentException tagError = assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of("device"), List.of("model")));
        assertTrue(tagError.getMessage().contains("TAG"));
        assertTrue(tagError.getMessage().contains("device"));

        final IllegalArgumentException attributeError = assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of(), List.of("model")));
        assertTrue(attributeError.getMessage().contains("ATTRIBUTE"));
        assertTrue(attributeError.getMessage().contains("model"));
    }

    @Test
    public void testInvalidFieldConfiguration() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.STRING),
                field("model", RecordFieldType.STRING),
                field("value", RecordFieldType.DOUBLE));

        assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of("missing"), List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of(), List.of("missing")));
        assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of("device", "device"), List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of("device"), List.of("device")));
        assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of("time"), List.of()));
        assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of(), List.of("time")));
    }

    @Test
    public void testUnsupportedFieldType() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("value", RecordFieldType.DECIMAL));
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> TableWriteMapping.from(schema, "time", List.of(), List.of()));
        assertTrue(error.getMessage().contains("value"));
        assertTrue(error.getMessage().contains("DECIMAL"));
    }

    @Test
    public void testInvalidTagValue() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.STRING),
                field("value", RecordFieldType.DOUBLE));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", List.of("device"), List.of());

        final Record nullTag = new MapRecord(schema, values("time", 1L, "device", null, "value", 1.0D));
        final Tablet tablet = mapping.createTablet("metrics", 2);
        assertThrows(IllegalArgumentException.class, () -> mapping.addValues(tablet, nullTag, 0));

        final Record emptyTag = new MapRecord(schema, values("time", 1L, "device", "", "value", 1.0D));
        assertThrows(IllegalArgumentException.class, () -> mapping.addValues(tablet, emptyTag, 0));
    }

    @Test
    public void testConversionFailure() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("device", RecordFieldType.STRING),
                field("status", RecordFieldType.INT),
                field("ratio", RecordFieldType.DOUBLE),
                field("active", RecordFieldType.BOOLEAN));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", List.of("device"), List.of());

        final Tablet tablet = mapping.createTablet("metrics", 2);
        final Record badInt = new MapRecord(schema, values("time", 1L, "device", "d", "status", "not-a-number", "ratio", 1.0D, "active", true));
        final IllegalArgumentException intError = assertThrows(IllegalArgumentException.class,
                () -> mapping.addValues(tablet, badInt, 0));
        assertTrue(intError.getMessage().contains("status"));

        final Record badBoolean = new MapRecord(schema, values("time", 1L, "device", "d", "status", 1, "ratio", 1.0D, "active", "maybe"));
        assertThrows(IllegalArgumentException.class, () -> mapping.addValues(tablet, badBoolean, 0));

        final Record nullTime = new MapRecord(schema, values("time", null, "device", "d", "status", 1, "ratio", 1.0D, "active", true));
        assertThrows(IllegalArgumentException.class, () -> mapping.getTimestamp(nullTime));
    }

    @Test
    public void testEmptyTagsAndAttributes() {
        final RecordSchema schema = schema(
                field("time", RecordFieldType.TIMESTAMP),
                field("value", RecordFieldType.DOUBLE));
        final TableWriteMapping mapping = TableWriteMapping.from(schema, "time", new ArrayList<>(), null);
        assertEquals(1, mapping.getColumns().size());
        assertEquals("value", mapping.getColumns().get(0).getName());
        assertEquals(ColumnCategory.FIELD, mapping.getColumns().get(0).getCategory());

        final Tablet tablet = mapping.createTablet("metrics", 1);
        final Record record = new MapRecord(schema, values("time", 1L, "value", null));
        tablet.addTimestamp(0, mapping.getTimestamp(record));
        mapping.addValues(tablet, record, 0);
        assertTrue(tablet.isNull(0, 0));
    }
}
