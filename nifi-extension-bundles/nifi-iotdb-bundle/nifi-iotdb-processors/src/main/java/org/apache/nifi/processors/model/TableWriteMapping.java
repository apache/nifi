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
package org.apache.nifi.processors.model;

import org.apache.nifi.serialization.record.DataType;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.record.Tablet;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public final class TableWriteMapping {
    private static final Set<RecordFieldType> TIME_FIELD_TYPES = EnumSet.of(
            RecordFieldType.TIMESTAMP,
            RecordFieldType.TIME,
            RecordFieldType.DATE,
            RecordFieldType.LONG);

    private final String timeField;
    private final List<TableColumn> columns;

    private TableWriteMapping(final String timeField, final List<TableColumn> columns) {
        this.timeField = timeField;
        this.columns = List.copyOf(columns);
    }

    public static TableWriteMapping from(
            final RecordSchema recordSchema,
            final String timeFieldProperty,
            final List<String> tagFields,
            final List<String> attributeFields) {
        if (recordSchema == null) {
            throw new IllegalArgumentException("Record schema is required");
        }
        final String timeField = timeFieldProperty == null ? "" : timeFieldProperty.trim();
        if (timeField.isEmpty()) {
            throw new IllegalArgumentException("Time Field must not be blank");
        }
        if (!recordSchema.getFieldNames().contains(timeField)) {
            throw new IllegalArgumentException(String.format("Time Field [%s] not found in Record schema", timeField));
        }
        final DataType timeFieldDataType = recordSchema.getDataType(timeField)
                .orElseThrow(() -> new IllegalArgumentException(String.format("Time Field [%s] has no data type", timeField)));
        final RecordFieldType timeFieldType = timeFieldDataType.getFieldType();
        if (!TIME_FIELD_TYPES.contains(timeFieldType)) {
            throw new IllegalArgumentException(String.format(
                    "Time Field [%s] must have a time type %s, but was [%s]",
                    timeField, TIME_FIELD_TYPES, timeFieldType));
        }

        final List<String> tags = normalizeFieldList(tagFields);
        final List<String> attributes = normalizeFieldList(attributeFields);
        validateFieldList("TAG", tags, recordSchema);
        validateFieldList("ATTRIBUTE", attributes, recordSchema);

        final Set<String> allNames = new LinkedHashSet<>(recordSchema.getFieldNames());
        final Set<String> tagSet = new HashSet<>(tags);
        final Set<String> attributeSet = new HashSet<>(attributes);
        if (tagSet.contains(timeField)) {
            throw new IllegalArgumentException(String.format("Time Field [%s] cannot be listed in Tag Fields", timeField));
        }
        if (attributeSet.contains(timeField)) {
            throw new IllegalArgumentException(String.format("Time Field [%s] cannot be listed in Attribute Fields", timeField));
        }
        final Set<String> overlap = new HashSet<>(tagSet);
        overlap.retainAll(attributeSet);
        if (!overlap.isEmpty()) {
            throw new IllegalArgumentException(String.format(
                    "Fields cannot be listed as both TAG and ATTRIBUTE: %s", overlap));
        }
        if (!allNames.containsAll(tags)) {
            final Set<String> missing = new LinkedHashSet<>(tags);
            missing.removeAll(allNames);
            throw new IllegalArgumentException(String.format("TAG fields not found in Record schema: %s", missing));
        }
        if (!allNames.containsAll(attributes)) {
            final Set<String> missing = new LinkedHashSet<>(attributes);
            missing.removeAll(allNames);
            throw new IllegalArgumentException(String.format("ATTRIBUTE fields not found in Record schema: %s", missing));
        }

        final List<TableColumn> columns = new ArrayList<>();
        for (final String tag : tags) {
            final RecordFieldType fieldType = getFieldType(recordSchema, tag);
            if (fieldType != RecordFieldType.STRING) {
                throw new IllegalArgumentException(String.format(
                        "TAG field [%s] must have Record type STRING, but was [%s]", tag, fieldType));
            }
            columns.add(new TableColumn(tag, TSDataType.STRING, ColumnCategory.TAG));
        }
        for (final String attribute : attributes) {
            final RecordFieldType fieldType = getFieldType(recordSchema, attribute);
            if (fieldType != RecordFieldType.STRING) {
                throw new IllegalArgumentException(String.format(
                        "ATTRIBUTE field [%s] must have Record type STRING, but was [%s]", attribute, fieldType));
            }
            columns.add(new TableColumn(attribute, TSDataType.STRING, ColumnCategory.ATTRIBUTE));
        }
        for (final String fieldName : recordSchema.getFieldNames()) {
            if (fieldName.equals(timeField) || tagSet.contains(fieldName) || attributeSet.contains(fieldName)) {
                continue;
            }
            final RecordFieldType fieldType = getFieldType(recordSchema, fieldName);
            final TSDataType dataType = toFieldDataType(fieldType, fieldName);
            columns.add(new TableColumn(fieldName, dataType, ColumnCategory.FIELD));
        }
        return new TableWriteMapping(timeField, columns);
    }

    private static List<String> normalizeFieldList(final List<String> fields) {
        if (fields == null) {
            return List.of();
        }
        final List<String> normalized = new ArrayList<>();
        final Set<String> seen = new HashSet<>();
        for (final String field : fields) {
            if (field == null) {
                continue;
            }
            final String trimmed = field.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            if (!seen.add(trimmed)) {
                throw new IllegalArgumentException(String.format("Field [%s] is listed more than once", trimmed));
            }
            normalized.add(trimmed);
        }
        return normalized;
    }

    private static void validateFieldList(final String kind, final List<String> fields, final RecordSchema recordSchema) {
        for (final String field : fields) {
            if (!recordSchema.getFieldNames().contains(field)) {
                throw new IllegalArgumentException(String.format(
                        "%s field [%s] not found in Record schema", kind, field));
            }
        }
    }

    private static RecordFieldType getFieldType(final RecordSchema recordSchema, final String fieldName) {
        final DataType dataType = recordSchema.getDataType(fieldName)
                .orElseThrow(() -> new IllegalArgumentException(String.format("Field [%s] has no data type", fieldName)));
        return dataType.getFieldType();
    }

    private static TSDataType toFieldDataType(final RecordFieldType fieldType, final String fieldName) {
        return switch (fieldType) {
            case STRING -> TSDataType.STRING;
            case BOOLEAN -> TSDataType.BOOLEAN;
            case INT -> TSDataType.INT32;
            case LONG -> TSDataType.INT64;
            case FLOAT -> TSDataType.FLOAT;
            case DOUBLE -> TSDataType.DOUBLE;
            case TIMESTAMP -> TSDataType.TIMESTAMP;
            case DATE -> TSDataType.DATE;
            default -> throw new IllegalArgumentException(String.format(
                    "Field [%s] has unsupported Record type [%s] for an IoTDB table FIELD column", fieldName, fieldType));
        };
    }

    public String getTimeField() {
        return timeField;
    }

    public List<TableColumn> getColumns() {
        return columns;
    }

    public Tablet createTablet(final String tableName, final int maxRowNumber) {
        final List<String> columnNames = new ArrayList<>(columns.size());
        final List<TSDataType> dataTypes = new ArrayList<>(columns.size());
        final List<ColumnCategory> categories = new ArrayList<>(columns.size());
        for (final TableColumn column : columns) {
            columnNames.add(column.getName());
            dataTypes.add(column.getDataType());
            categories.add(column.getCategory());
        }
        return new Tablet(tableName, columnNames, dataTypes, categories, maxRowNumber);
    }

    public long getTimestamp(final Record record) {
        final Object value = record.getValue(timeField);
        if (value == null) {
            throw new IllegalArgumentException(String.format("Time Field [%s] must not be null", timeField));
        }
        final Long timestamp = toTimestampMillis(value);
        if (timestamp == null) {
            throw new IllegalArgumentException(String.format(
                    "Time Field [%s] value [%s] of type [%s] cannot be converted to a timestamp",
                    timeField, value, value.getClass().getName()));
        }
        return timestamp;
    }

    public void addValues(final Tablet tablet, final Record record, final int rowIndex) {
        for (final TableColumn column : columns) {
            final Object rawValue = record.getValue(column.getName());
            final Object value;
            try {
                value = convertValue(rawValue, column.getDataType());
            } catch (final RuntimeException e) {
                throw new IllegalArgumentException(String.format(
                        "Value [%s] of field [%s] cannot be converted to type [%s]",
                        rawValue, column.getName(), column.getDataType()), e);
            }
            if (column.getCategory() == ColumnCategory.TAG) {
                if (value == null || ((String) value).isEmpty()) {
                    throw new IllegalArgumentException(String.format(
                            "TAG field [%s] must not be null or empty", column.getName()));
                }
            }
            tablet.addValue(column.getName(), rowIndex, value);
        }
    }

    private static Object convertValue(final Object value, final TSDataType dataType) {
        if (value == null) {
            return null;
        }
        return switch (dataType) {
            case STRING -> toText(value);
            case BOOLEAN -> toBoolean(value);
            case INT32 -> toInt(value);
            case INT64 -> toLong(value);
            case FLOAT -> toFloat(value);
            case DOUBLE -> toDouble(value);
            case TIMESTAMP -> {
                final Long timestamp = toTimestampMillis(value);
                if (timestamp == null) {
                    throw new IllegalArgumentException(String.format(
                            "Value [%s] of type [%s] is not a timestamp", value, value.getClass().getName()));
                }
                yield timestamp;
            }
            case DATE -> toLocalDate(value);
            default -> throw new IllegalArgumentException(String.format("Unsupported IoTDB data type [%s]", dataType));
        };
    }

    private static String toText(final Object value) {
        if (value instanceof final String string) {
            return string;
        }
        if (value instanceof final Binary binary) {
            return binary.getStringValue(StandardCharsets.UTF_8);
        }
        if (value instanceof CharSequence || value instanceof Character || value instanceof Number || value instanceof Boolean) {
            return String.valueOf(value);
        }
        throw new IllegalArgumentException(String.format(
                "Value of type [%s] is not a string", value.getClass().getName()));
    }

    private static Boolean toBoolean(final Object value) {
        if (value instanceof final Boolean bool) {
            return bool;
        }
        if (value instanceof final String string) {
            final String normalized = string.trim().toLowerCase(Locale.ROOT);
            if ("true".equals(normalized)) {
                return Boolean.TRUE;
            }
            if ("false".equals(normalized)) {
                return Boolean.FALSE;
            }
        }
        throw new IllegalArgumentException(String.format("Value [%s] is not a boolean", value));
    }

    private static Integer toInt(final Object value) {
        if (value instanceof final Integer integer) {
            return integer;
        }
        if (value instanceof Short || value instanceof Byte) {
            return ((Number) value).intValue();
        }
        if (value instanceof final Long longValue) {
            return Math.toIntExact(longValue);
        }
        if (value instanceof final Number number) {
            final double doubleValue = number.doubleValue();
            if (!Double.isFinite(doubleValue) || doubleValue != Math.rint(doubleValue)
                    || doubleValue < Integer.MIN_VALUE || doubleValue > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(String.format("Value [%s] is not a 32-bit integer", number));
            }
            return (int) doubleValue;
        }
        if (value instanceof final String string) {
            return Integer.parseInt(string.trim());
        }
        throw new IllegalArgumentException(String.format("Value of type [%s] is not an integer", value.getClass().getName()));
    }

    private static Long toLong(final Object value) {
        if (value instanceof final Long longValue) {
            return longValue;
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        if (value instanceof final Number number) {
            final BigDecimal decimal;
            try {
                decimal = new BigDecimal(number.toString());
            } catch (final NumberFormatException e) {
                throw new IllegalArgumentException(String.format("Value [%s] is not a 64-bit integer", number), e);
            }
            return decimal.longValueExact();
        }
        if (value instanceof final String string) {
            return Long.parseLong(string.trim());
        }
        throw new IllegalArgumentException(String.format("Value of type [%s] is not a long", value.getClass().getName()));
    }

    private static Float toFloat(final Object value) {
        if (value instanceof final Number number) {
            return number.floatValue();
        }
        if (value instanceof final String string) {
            return Float.parseFloat(string.trim());
        }
        throw new IllegalArgumentException(String.format("Value of type [%s] is not a float", value.getClass().getName()));
    }

    private static Double toDouble(final Object value) {
        if (value instanceof final Number number) {
            return number.doubleValue();
        }
        if (value instanceof final String string) {
            return Double.parseDouble(string.trim());
        }
        throw new IllegalArgumentException(String.format("Value of type [%s] is not a double", value.getClass().getName()));
    }

    private static Long toTimestampMillis(final Object value) {
        if (value instanceof final Timestamp timestamp) {
            return timestamp.getTime();
        }
        if (value instanceof final Date date) {
            return date.getTime();
        }
        if (value instanceof final Time time) {
            return time.getTime();
        }
        if (value instanceof final java.util.Date date) {
            return date.getTime();
        }
        if (value instanceof final Instant instant) {
            return instant.toEpochMilli();
        }
        if (value instanceof final LocalDateTime dateTime) {
            return dateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        }
        if (value instanceof final LocalDate localDate) {
            return localDate.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
        }
        if (value instanceof final Number number) {
            if (number instanceof Double || number instanceof Float || number instanceof BigDecimal) {
                final BigDecimal decimal = new BigDecimal(number.toString());
                return decimal.longValueExact();
            }
            return number.longValue();
        }
        if (value instanceof final String string) {
            final String trimmed = string.trim();
            if (trimmed.isEmpty()) {
                return null;
            }
            try {
                return Long.parseLong(trimmed);
            } catch (final NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static LocalDate toLocalDate(final Object value) {
        if (value instanceof final LocalDate localDate) {
            return localDate;
        }
        if (value instanceof final Date date) {
            return date.toLocalDate();
        }
        if (value instanceof final java.util.Date date) {
            return new Date(date.getTime()).toLocalDate();
        }
        if (value instanceof final String string) {
            return LocalDate.parse(string.trim());
        }
        throw new IllegalArgumentException(String.format("Value [%s] is not a date", value));
    }
}
