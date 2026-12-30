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
package org.apache.nifi.cdc.mysql.processors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CaptureChangeMySQLIT {

    private static final String MYSQL_IMAGE = "mysql:8.4";

    private static final String ROOT_USER = "root";

    private static final int MYSQL_PORT = 3306;

    private static final String CREATE_TABLE = """
            CREATE TABLE integers (
                id INT PRIMARY KEY,
                tiny_unsigned TINYINT UNSIGNED,
                tiny_one_unsigned TINYINT(1) UNSIGNED,
                small_unsigned SMALLINT UNSIGNED,
                medium_unsigned MEDIUMINT UNSIGNED,
                int_unsigned INT UNSIGNED,
                int_zerofill INT ZEROFILL,
                big_unsigned BIGINT UNSIGNED,
                tiny_signed TINYINT,
                tiny_one_signed TINYINT(1),
                small_signed SMALLINT,
                medium_signed MEDIUMINT,
                int_signed INT,
                big_signed BIGINT
            )
            """;

    private static final String MAXIMUM_VALUES = "255, 255, 65535, 16777215, 4294967295, 4294967295, 18446744073709551615, 127, 127, 32767, 8388607, 2147483647, 9223372036854775807";

    private static final String SIGN_BIT_VALUES = "128, 128, 32768, 8388608, 2147483648, 2147483648, 9223372036854775808, -128, -128, -32768, -8388608, -2147483648, -9223372036854775808";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static MySQLContainer mysql;

    @BeforeAll
    static void startContainer() {
        mysql = new MySQLContainer(DockerImageName.parse(MYSQL_IMAGE));
        mysql.start();
    }

    @AfterAll
    static void stopContainer() {
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testIntegerColumnValues() throws Exception {
        final TestRunner runner = getTestRunner();

        try (Connection connection = getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(CREATE_TABLE);

            // Connect to the server before changing rows in order to receive the associated events
            runner.run(1, false, true);

            statement.execute("INSERT INTO integers VALUES (1, %s)".formatted(MAXIMUM_VALUES));
            statement.execute("REPLACE INTO integers VALUES (1, %s)".formatted(SIGN_BIT_VALUES));
            statement.execute("DELETE FROM integers");
        }

        final List<JsonNode> events = getRowEvents(runner, 3);

        final JsonNode inserted = events.get(0);
        assertEquals("insert", inserted.get("type").asText());
        assertEquals("1, " + MAXIMUM_VALUES, getColumnValues(inserted, "value"));

        final JsonNode updated = events.get(1);
        assertEquals("update", updated.get("type").asText());
        assertEquals("1, " + MAXIMUM_VALUES, getColumnValues(updated, "last_value"));
        assertEquals("1, " + SIGN_BIT_VALUES, getColumnValues(updated, "value"));

        final JsonNode deleted = events.get(2);
        assertEquals("delete", deleted.get("type").asText());
        assertEquals("1, " + SIGN_BIT_VALUES, getColumnValues(deleted, "value"));
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testIntegerColumnValuesTableDefinitionDifferent() throws Exception {
        final TestRunner runner = getTestRunner();

        try (Connection connection = getConnection(); Statement statement = connection.createStatement()) {
            // Generated primary key is present in events but not in the columns selected from the table
            statement.execute("SET SESSION sql_generate_invisible_primary_key = ON");
            statement.execute("CREATE TABLE altered (difference INT, quantity INT UNSIGNED)");

            runner.run(1, false, true);

            statement.execute("INSERT INTO altered VALUES (-1, 3000000000)");
            statement.execute("ALTER TABLE altered MODIFY quantity BIGINT UNSIGNED");
        }

        final JsonNode inserted = getRowEvents(runner, 1).getFirst();
        assertEquals("1, -1, 3000000000", getColumnValues(inserted, "value"));
    }

    private TestRunner getTestRunner() {
        final TestRunner runner = TestRunners.newTestRunner(CaptureChangeMySQL.class);
        runner.setProperty(CaptureChangeMySQL.HOSTS, "%s:%d".formatted(mysql.getHost(), mysql.getMappedPort(MYSQL_PORT)));
        runner.setProperty(CaptureChangeMySQL.USERNAME, ROOT_USER);
        runner.setProperty(CaptureChangeMySQL.PASSWORD, mysql.getPassword());
        runner.setProperty(CaptureChangeMySQL.SSL_MODE, SSLMode.DISABLED.name());
        runner.setProperty(CaptureChangeMySQL.RETRIEVE_ALL_RECORDS, Boolean.FALSE.toString());
        return runner;
    }

    private Connection getConnection() throws SQLException {
        return DriverManager.getConnection(mysql.getJdbcUrl(), ROOT_USER, mysql.getPassword());
    }

    private List<JsonNode> getRowEvents(final TestRunner runner, final int expected) throws IOException, InterruptedException {
        while (runner.getFlowFilesForRelationship(CaptureChangeMySQL.REL_SUCCESS).size() < expected) {
            TimeUnit.MILLISECONDS.sleep(100);
            runner.run(1, false, false);
        }
        runner.stop();

        final List<JsonNode> events = new ArrayList<>();
        for (final MockFlowFile flowFile : runner.getFlowFilesForRelationship(CaptureChangeMySQL.REL_SUCCESS)) {
            events.add(OBJECT_MAPPER.readTree(flowFile.toByteArray()));
        }
        return events;
    }

    private String getColumnValues(final JsonNode event, final String fieldName) {
        final List<String> values = new ArrayList<>();
        for (final JsonNode column : event.get("columns")) {
            values.add(column.get(fieldName).asText());
        }
        return String.join(", ", values);
    }
}
