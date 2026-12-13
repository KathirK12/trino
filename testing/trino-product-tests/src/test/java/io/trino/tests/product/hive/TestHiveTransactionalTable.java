/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.tests.product.hive;

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Optional;
import java.util.regex.Pattern;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_DEFAULT;
import static io.trino.tests.product.hive.BucketingType.NONE;
import static io.trino.tests.product.hive.TransactionalTableType.ACID;
import static io.trino.tests.product.hive.TransactionalTableType.INSERT_ONLY;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke tests for Hive ACID and insert-only transactional table interoperability.
 */
@ProductTest
@RequiresEnvironment(HiveTransactionalEnvironment.class)
@TestGroup.HiveTransactional
class TestHiveTransactionalTable
{
    private static final int TEST_TIMEOUT = 15 * 60 * 1000;
    private static final Pattern ORIGINAL_FILE_MATCHER = Pattern.compile(".*/\\d+_\\d+(_[^/]+)?$");

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadFullAcidPartitionedBucketed(HiveTransactionalEnvironment env)
    {
        String tableName = "test_read_full_acid_part_bucketed_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT, fcol INT) " +
                    "PARTITIONED BY (part_col INT) " +
                    BUCKETED_DEFAULT.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    hiveTableProperties(ACID, BUCKETED_DEFAULT));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " PARTITION (part_col=2) VALUES (21, 1), (22, 2), (24, 4)");
            env.executeHiveUpdate("DELETE FROM " + tableName + " WHERE fcol = 4");
            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (20, 3)");

            String selectSql = "SELECT col, fcol FROM " + tableName + " ORDER BY col";
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(21, 1), row(22, 2));

            env.compactTableAndWait("minor", tableName, Duration.ofMinutes(6));
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(21, 1), row(22, 2));

            env.executeHiveUpdate("DELETE FROM " + tableName + " WHERE fcol = 2");
            env.executeHiveUpdate("UPDATE " + tableName + " SET col = 23 WHERE fcol = 1 AND part_col = 2");
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(23, 1));

            env.compactTableAndWait("major", tableName, Duration.ofMinutes(6));
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(23, 1));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadAndWriteInsertOnly(HiveTransactionalEnvironment env)
    {
        String tableName = "test_insert_only_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT) " +
                    "PARTITIONED BY (part_col INT) " +
                    "STORED AS ORC " +
                    hiveTableProperties(INSERT_ONLY, NONE));

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (1)");
            env.executeTrinoUpdate("INSERT INTO hive.default." + tableName + " (col, part_col) VALUES (2, 2)");
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " WHERE part_col = 2 ORDER BY col"))
                    .containsExactlyInOrder(row(1), row(2));
            assertThat(env.executeHive("SELECT col FROM " + tableName + " WHERE part_col = 2 ORDER BY col"))
                    .containsExactlyInOrder(row(1), row(2));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " PARTITION (part_col=2) VALUES (3)");
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " WHERE part_col = 2"))
                    .containsOnly(row(3));

            String bucketedTable = "test_insert_only_bucketed_" + randomNameSuffix();
            env.executeHiveUpdate("CREATE TABLE " + bucketedTable + " (col INT, fcol INT) " +
                    BUCKETED_DEFAULT.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    hiveTableProperties(INSERT_ONLY, BUCKETED_DEFAULT));
            try {
                env.executeTrinoUpdate("INSERT INTO hive.default." + bucketedTable + " VALUES (10, 1), (20, 2)");
                verifySelectForTrinoAndHive(env, "SELECT col, fcol FROM " + bucketedTable, row(10, 1), row(20, 2));
            }
            finally {
                env.executeHiveUpdate("DROP TABLE IF EXISTS " + bucketedTable);
            }
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadFullAcidWithOriginalFiles(HiveTransactionalEnvironment env)
    {
        String tableName = "test_full_acid_original_files_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT, fcol INT) " +
                    "PARTITIONED BY (part_col INT) " +
                    BUCKETED_DEFAULT.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    "TBLPROPERTIES ('transactional'='false')");

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (21, 1), (22, 2)");
            assertThat(env.executeTrino("SELECT \"$path\" FROM " + tableName + " WHERE col = 21").column(1))
                    .isNotEmpty()
                    .allSatisfy(path -> assertThat((String) path).matches(ORIGINAL_FILE_MATCHER));

            env.executeHiveUpdate("ALTER TABLE " + tableName + " SET " + hiveTableProperties(ACID, BUCKETED_DEFAULT));
            assertThat(env.executeTrino("SELECT col, fcol FROM " + tableName)).containsOnly(row(21, 1), row(22, 2));

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (20, 3)");
            env.executeTrinoUpdate("DELETE FROM " + tableName + " WHERE fcol = 2");
            env.executeHiveUpdate("UPDATE " + tableName + " SET col = 23 WHERE fcol = 1 AND part_col = 2");
            verifySelectForTrinoAndHive(env, "SELECT col, fcol FROM " + tableName, row(20, 3), row(23, 1));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testInsertDeleteUpdateWithTrinoAndHive(HiveTransactionalEnvironment env)
    {
        String tableName = "test_update_insert_delete_trino_hive_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(format("CREATE TABLE %s (col1 TINYINT, col2 INT, col3 BIGINT, col4 INT, col5 TINYINT) WITH (transactional = true)", tableName));

            env.executeTrinoUpdate(format("INSERT INTO %s (col1, col2, col3, col4, col5) VALUES (1, 2, 3, 4, 5), (21, 22, 23, 24, 25)", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 1, 2, 3L, 4, (byte) 5), row((byte) 21, 22, 23L, 24, (byte) 25));

            env.executeTrinoUpdate(format("UPDATE %s SET col5 = col4, col1 = col3, col3 = col2, col4 = col5, col2 = col1 WHERE col1 = 21", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 1, 2, 3L, 4, (byte) 5), row((byte) 23, 21, 22L, 25, (byte) 24));

            env.executeHiveUpdate(format("INSERT INTO %s (col1, col2, col3, col4, col5) VALUES (31, 32, 33, 34, 35)", tableName));
            env.executeTrinoUpdate(format("DELETE FROM %s WHERE col1 = 23", tableName));
            env.executeHiveUpdate(format("UPDATE %s SET col5 = col4, col1 = col3, col3 = col2, col4 = col5, col2 = col1 WHERE col1 = 31", tableName));
            env.executeHiveUpdate(format("DELETE FROM %s WHERE col5 = 5", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 33, 31, 32L, 35, (byte) 34));

            env.compactTableAndWait("major", tableName, Duration.ofMinutes(6));
            env.executeTrinoUpdate(format("UPDATE %s SET col2 = 99 WHERE col1 = 33", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 33, 99, 32L, 35, (byte) 34));

            // Partitioned and bucketed ACID table created and updated by Trino
            String partBucketedTable = "test_acid_part_bucketed_trino_" + randomNameSuffix();
            env.executeTrinoUpdate(format(
                    "CREATE TABLE %s (col1 INT, col2 INT, part_col INT) " +
                            "WITH (transactional = true, partitioned_by = ARRAY['part_col'], bucketed_by = ARRAY['col1'], bucket_count = 4)",
                    partBucketedTable));
            try {
                env.executeTrinoUpdate(format("INSERT INTO %s VALUES (1, 10, 100), (2, 20, 100), (3, 30, 200)", partBucketedTable));
                env.executeTrinoUpdate(format("UPDATE %s SET col2 = 25 WHERE col1 = 2", partBucketedTable));
                env.executeTrinoUpdate(format("DELETE FROM %s WHERE col1 = 1", partBucketedTable));
                verifySelectForTrinoAndHive(env, "SELECT col1, col2, part_col FROM " + partBucketedTable, row(2, 25, 100), row(3, 30, 200));
            }
            finally {
                env.executeHiveUpdate("DROP TABLE IF EXISTS " + partBucketedTable);
            }
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadAfterMultiInsertAndDelete(HiveTransactionalEnvironment env)
    {
        // Regression test for HIVE-16832: multi-insert encodes non-zero statementId inside ORC bucketId
        // while originalTransactionId and rowId can match across rows.
        String tableName = "partitioned_multi_insert_" + randomNameSuffix();
        String dataTableName = "tmp_data_table_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(format(
                    "CREATE TABLE %s (a int, b int, c varchar(5)) WITH " +
                            "(transactional = true, partitioned_by = ARRAY['c'], bucketed_by = ARRAY['a'], bucket_count = 2)",
                    tableName));
            env.executeTrinoUpdate(format("CREATE TABLE %s (x int)", dataTableName));
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES 1", dataTableName));

            env.executeHiveUpdate(format(
                    "FROM %s INSERT INTO %s partition(c) SELECT 0, 0, 'c' || x INSERT INTO %2$s partition(c='c1') SELECT 0, 1",
                    dataTableName,
                    tableName));
            env.executeHiveUpdate(format("DELETE FROM %s WHERE b = 1", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row(0, 0, "c1"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + dataTableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testInsertRowIdCorrectness(HiveTransactionalEnvironment env)
    {
        String tableName = "test_insert_row_id_correctness_" + randomNameSuffix();
        try {
            // tpch.tiny.supplier spans multiple ORC writer pages to exercise row numbering across pages.
            env.executeTrinoUpdate(format(
                    "CREATE TABLE %s (" +
                            "  suppkey bigint," +
                            "  name varchar(25)," +
                            "  address varchar(40)," +
                            "  nationkey bigint," +
                            "  phone varchar(15)," +
                            "  acctbal double," +
                            "  comment varchar(101))" +
                            " WITH (transactional = true)",
                    tableName));
            env.executeTrinoUpdate(format("INSERT INTO %s SELECT * FROM tpch.tiny.supplier", tableName));

            int supplierRows = 100;
            verifySelectForTrinoAndHive(env, "SELECT count(*) FROM " + tableName, row((long) supplierRows));

            String queryTarget = format(" FROM %s WHERE suppkey = 10", tableName);
            assertThat(env.executeTrino("SELECT count(*)" + queryTarget)).containsOnly(row(1L));
            assertThat(env.executeTrino("DELETE" + queryTarget)).containsOnly(row(1L));
            verifySelectForTrinoAndHive(env, "SELECT count(*) FROM " + tableName, row((long) (supplierRows - 1)));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testVerifyEnvironmentHiveTransactionalByDefault(HiveTransactionalEnvironment env)
            throws SQLException
    {
        String tableName = "test_hive_transactional_by_default_" + randomNameSuffix();
        env.executeHiveUpdate("CREATE TABLE default." + tableName + "(a bigint) STORED AS ORC");
        try {
            assertThat(getTableProperty(env, "default." + tableName, "transactional"))
                    .contains("true");
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testDmlFailsInExplicitTrinoTransaction(HiveTransactionalEnvironment env)
            throws SQLException
    {
        String tableName = "test_explicit_tx_dml_" + randomNameSuffix();
        env.executeTrinoUpdate(format("CREATE TABLE %s (a_string varchar) WITH (format = 'ORC', transactional = true)", tableName));
        try {
            assertFailsInExplicitTransaction(
                    env,
                    format("INSERT INTO %s (a_string) VALUES ('Commander Bun Bun')", tableName),
                    "Inserting into Hive transactional tables is not supported in explicit transactions (use autocommit mode)");
            assertFailsInExplicitTransaction(
                    env,
                    format("UPDATE %s SET a_string = 'Commander Bun Bun'", tableName),
                    "Merging into Hive transactional tables is not supported in explicit transactions (use autocommit mode)");
            assertFailsInExplicitTransaction(
                    env,
                    format("DELETE FROM %s WHERE a_string = 'Commander Bun Bun'", tableName),
                    "Merging into Hive transactional tables is not supported in explicit transactions (use autocommit mode)");
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    private static void assertFailsInExplicitTransaction(HiveTransactionalEnvironment env, String dmlSql, String expectedMessage)
            throws SQLException
    {
        try (Connection connection = env.createTrinoConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("START TRANSACTION");
            assertThatThrownBy(() -> statement.execute(dmlSql))
                    .hasMessageContaining(expectedMessage);
        }
    }

    private static Optional<String> getTableProperty(HiveTransactionalEnvironment env, String tableName, String propertyName)
            throws SQLException
    {
        try (Connection connection = env.createHiveConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SHOW TBLPROPERTIES " + tableName)) {
            while (resultSet.next()) {
                if (propertyName.equals(resultSet.getString("prpt_name"))) {
                    return Optional.of(resultSet.getString("prpt_value"));
                }
            }
        }
        return Optional.empty();
    }

    private static void verifySelectForTrinoAndHive(HiveTransactionalEnvironment env, String query, Row... expectedRows)
    {
        assertThat(env.executeTrino(query)).containsOnly(expectedRows);
        assertThat(env.executeHive(query)).containsOnly(expectedRows);
    }

    private static String hiveTableProperties(TransactionalTableType transactionalTableType, BucketingType bucketingType)
    {
        ImmutableList.Builder<String> tableProperties = ImmutableList.builder();
        tableProperties.addAll(transactionalTableType.getHiveTableProperties());
        tableProperties.addAll(bucketingType.getHiveTableProperties());
        tableProperties.add("'NO_AUTO_COMPACTION'='true'");
        return tableProperties.build().stream().collect(joining(",", "TBLPROPERTIES (", ")"));
    }
}
