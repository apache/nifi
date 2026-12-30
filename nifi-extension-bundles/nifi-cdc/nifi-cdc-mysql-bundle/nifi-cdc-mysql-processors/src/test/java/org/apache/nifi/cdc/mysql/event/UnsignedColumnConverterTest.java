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

import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.BitSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

class UnsignedColumnConverterTest {

    private static final long TABLE_ID = 1;

    private static final long OTHER_TABLE_ID = 2;

    private final UnsignedColumnConverter converter = new UnsignedColumnConverter();

    @Test
    void testConvertRowsUnsigned() {
        final ColumnType[] columnTypes = {ColumnType.TINY, ColumnType.SHORT, ColumnType.INT24, ColumnType.LONG, ColumnType.LONGLONG, ColumnType.NEWDECIMAL, ColumnType.LONG};
        converter.addTableMap(getTableMap(TABLE_ID, columns(0, 1, 2, 3, 4, 5, 6), columnTypes));

        final Serializable[] row = {-1, -1, -1, -1, -1L, BigDecimal.TEN, null};
        converter.convertRows(getWriteRows(columns(0, 1, 2, 3, 4, 5, 6), row));

        assertArrayEquals(new Serializable[]{255, 65535, 16777215, 4294967295L, new BigInteger("18446744073709551615"), BigDecimal.TEN, null}, row);
    }

    @Test
    void testConvertRowsSigned() {
        converter.addTableMap(getTableMap(TABLE_ID, columns(1), ColumnType.LONG, ColumnType.LONG));

        final Serializable[] row = {-1, -1};
        converter.convertRows(getWriteRows(columns(0, 1), row));

        assertArrayEquals(new Serializable[]{-1, 4294967295L}, row);
    }

    @Test
    void testConvertRowsSignednessNotAvailable() {
        final TableMapEventData tableMap = getTableMap(TABLE_ID, columns(0), ColumnType.LONG);
        tableMap.setEventMetadata(null);
        converter.addTableMap(tableMap);

        final Serializable[] row = {-1};
        converter.convertRows(getWriteRows(columns(0), row));

        assertArrayEquals(new Serializable[]{-1}, row);
    }

    @Test
    void testConvertRowsMultipleTables() {
        converter.addTableMap(getTableMap(TABLE_ID, columns(0), ColumnType.LONG));
        converter.addTableMap(getTableMap(OTHER_TABLE_ID, columns(), ColumnType.LONG));

        final Serializable[] row = {-1};
        converter.convertRows(getWriteRows(columns(0), row));

        assertArrayEquals(new Serializable[]{4294967295L}, row);
    }

    @Test
    void testConvertRowsUpdateIncludedColumns() {
        converter.addTableMap(getTableMap(TABLE_ID, columns(0, 2), ColumnType.TINY, ColumnType.LONG, ColumnType.SHORT));

        final Serializable[] before = {-1};
        final Serializable[] after = {-1, -1};
        final UpdateRowsEventData updateRows = new UpdateRowsEventData();
        updateRows.setTableId(TABLE_ID);
        updateRows.setIncludedColumnsBeforeUpdate(columns(0));
        updateRows.setIncludedColumns(columns(1, 2));
        updateRows.setRows(List.of(Map.entry(before, after)));
        converter.convertRows(updateRows);

        assertArrayEquals(new Serializable[]{255}, before);
        assertArrayEquals(new Serializable[]{-1, 65535}, after);
    }

    private WriteRowsEventData getWriteRows(final BitSet includedColumns, final Serializable[] row) {
        final WriteRowsEventData writeRows = new WriteRowsEventData();
        writeRows.setTableId(TABLE_ID);
        writeRows.setIncludedColumns(includedColumns);
        writeRows.setRows(List.<Serializable[]>of(row));
        return writeRows;
    }

    private TableMapEventData getTableMap(final long tableId, final BitSet unsignedColumns, final ColumnType... columnTypes) {
        final byte[] columnTypeCodes = new byte[columnTypes.length];
        for (int i = 0; i < columnTypes.length; i++) {
            columnTypeCodes[i] = (byte) columnTypes[i].getCode();
        }

        final TableMapEventMetadata metadata = new TableMapEventMetadata();
        metadata.setSignedness(unsignedColumns);

        final TableMapEventData tableMap = new TableMapEventData();
        tableMap.setTableId(tableId);
        tableMap.setColumnTypes(columnTypeCodes);
        tableMap.setEventMetadata(metadata);
        return tableMap;
    }

    private BitSet columns(final int... columns) {
        final BitSet bitSet = new BitSet();
        for (final int column : columns) {
            bitSet.set(column);
        }
        return bitSet;
    }
}
