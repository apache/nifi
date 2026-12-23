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
package org.apache.nifi.processors.standard.db;

import org.apache.nifi.database.dialect.service.api.ColumnDefinition;
import org.apache.nifi.database.dialect.service.api.StandardColumnDefinition;
import org.apache.nifi.database.dialect.service.api.StandardQueryStatementRequest;
import org.apache.nifi.database.dialect.service.api.StatementRequest;
import org.apache.nifi.database.dialect.service.api.StatementType;
import org.apache.nifi.database.dialect.service.api.TableDefinition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DatabaseAdapterDatabaseDialectServiceTest {

    private static final String GENERIC_DATABASE_TYPE = "Generic";

    private static final String ORACLE_DATABASE_TYPE = "Oracle";

    private static final String TABLE_NAME = "RECORD";

    private static final String ID_COLUMN_NAME = "ID";

    private static final String DERIVED_TABLE = "SELECT ID, LABEL FROM RECORD";

    private static final String ZERO_RESULT_WHERE_CLAUSE = "1 = 0";

    @Test
    void testSelectStatementTypeDerivedTable() {
        final String sql = getSelectStatement(GENERIC_DATABASE_TYPE, DERIVED_TABLE, null);

        final String expected = "SELECT * FROM (%s) AS %s".formatted(DERIVED_TABLE, TABLE_NAME);
        assertEquals(expected, sql);
    }

    @Test
    void testSelectStatementTypeDerivedTableWhereClause() {
        final String sql = getSelectStatement(GENERIC_DATABASE_TYPE, DERIVED_TABLE, ZERO_RESULT_WHERE_CLAUSE);

        final String expected = "SELECT * FROM (%s) AS %s WHERE %s".formatted(DERIVED_TABLE, TABLE_NAME, ZERO_RESULT_WHERE_CLAUSE);
        assertEquals(expected, sql);
    }

    @Test
    void testSelectStatementTypeDerivedTableWhereClauseTableAliasWithoutKeyword() {
        final String sql = getSelectStatement(ORACLE_DATABASE_TYPE, DERIVED_TABLE, ZERO_RESULT_WHERE_CLAUSE);

        final String expected = "SELECT * FROM (%s) %s WHERE %s".formatted(DERIVED_TABLE, TABLE_NAME, ZERO_RESULT_WHERE_CLAUSE);
        assertEquals(expected, sql);
    }

    @Test
    void testSelectStatementTypeWhereClause() {
        final String sql = getSelectStatement(GENERIC_DATABASE_TYPE, null, ZERO_RESULT_WHERE_CLAUSE);

        final String expected = "SELECT %s FROM %s WHERE %s".formatted(ID_COLUMN_NAME, TABLE_NAME, ZERO_RESULT_WHERE_CLAUSE);
        assertEquals(expected, sql);
    }

    private String getSelectStatement(final String databaseType, final String derivedTable, final String whereClause) {
        final DatabaseAdapterDatabaseDialectService service = new DatabaseAdapterDatabaseDialectService(databaseType);

        final List<ColumnDefinition> columnDefinitions = List.of(new StandardColumnDefinition(ID_COLUMN_NAME));
        final TableDefinition tableDefinition = new TableDefinition(Optional.empty(), Optional.empty(), TABLE_NAME, columnDefinitions);
        final StatementRequest statementRequest = new StandardQueryStatementRequest(
                StatementType.SELECT, tableDefinition, Optional.ofNullable(derivedTable), Optional.ofNullable(whereClause), Optional.empty(), Optional.empty()
        );

        return service.getStatement(statementRequest).sql();
    }
}
