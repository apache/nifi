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
package org.apache.nifi.cdc.mysql.event;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;

import java.io.Serializable;
import java.math.BigInteger;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

/**
 * Converts values of unsigned integer columns, which the binary log client reads as signed numbers.
 * Conversion depends on the signedness included in Table Map events, and leaves values unchanged when the server does not provide it.
 */
public class UnsignedColumnConverter {

    private final Map<Long, TableMapEventData> tableMaps = new HashMap<>();

    public void addTableMap(final TableMapEventData tableMap) {
        tableMaps.put(tableMap.getTableId(), tableMap);
    }

    public void clear() {
        tableMaps.clear();
    }

    /**
     * Replace unsigned integer values in the rows of the event
     *
     * @param eventData Write, Update, or Delete Rows event
     */
    public void convertRows(final EventData eventData) {
        switch (eventData) {
            case WriteRowsEventData writeRows ->
                writeRows.getRows().forEach(row -> convertRow(writeRows.getTableId(), writeRows.getIncludedColumns(), row));
            case DeleteRowsEventData deleteRows ->
                deleteRows.getRows().forEach(row -> convertRow(deleteRows.getTableId(), deleteRows.getIncludedColumns(), row));
            case UpdateRowsEventData updateRows ->
                updateRows.getRows().forEach(row -> {
                    convertRow(updateRows.getTableId(), updateRows.getIncludedColumnsBeforeUpdate(), row.getKey());
                    convertRow(updateRows.getTableId(), updateRows.getIncludedColumns(), row.getValue());
                });
            default -> throw new IllegalArgumentException("Rows event expected [%s]".formatted(eventData.getClass().getName()));
        }
    }

    private void convertRow(final long tableId, final BitSet includedColumns, final Serializable[] row) {
        final TableMapEventData tableMap = tableMaps.get(tableId);
        final TableMapEventMetadata metadata = tableMap == null ? null : tableMap.getEventMetadata();
        final BitSet unsignedColumns = metadata == null ? null : metadata.getSignedness();
        if (unsignedColumns == null) {
            return;
        }

        // Rows contain values for included columns only
        int rowIndex = 0;
        for (int column = includedColumns.nextSetBit(0); column >= 0; column = includedColumns.nextSetBit(column + 1)) {
            if (unsignedColumns.get(column) && row[rowIndex] instanceof final Number number) {
                final ColumnType columnType = ColumnType.byCode(tableMap.getColumnTypes()[column] & 0xFF);
                row[rowIndex] = getUnsignedNumber(columnType, number);
            }
            rowIndex++;
        }
    }

    private Number getUnsignedNumber(final ColumnType columnType, final Number number) {
        return switch (columnType) {
            case TINY -> number.intValue() & 0xFF;
            case SHORT -> number.intValue() & 0xFFFF;
            case INT24 -> number.intValue() & 0xFFFFFF;
            case LONG -> Integer.toUnsignedLong(number.intValue());
            case LONGLONG -> new BigInteger(Long.toUnsignedString(number.longValue()));
            default -> number;
        };
    }
}
