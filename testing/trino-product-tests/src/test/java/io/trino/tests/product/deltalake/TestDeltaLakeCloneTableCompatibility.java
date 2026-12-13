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
package io.trino.tests.product.deltalake;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeCloneTableCompatibility
{
    @Test
    void testReadShallowCloneTableWithSourceDeletionVector(DeltaLakeOssEnvironment env)
    {
        String bucketName = env.getBucketName();
        String baseTable = "test_dv_base_table_" + randomNameSuffix();
        String clonedTable = "test_dv_clone_table_" + randomNameSuffix();
        String directoryName = "clone-deletion-vector-compatibility-test-";
        try {
            env.executeSparkUpdate("CREATE TABLE default." + baseTable +
                    " (a_int INT, b_string STRING) USING delta PARTITIONED BY (b_string) " +
                    "LOCATION 's3://" + bucketName + "/" + directoryName + baseTable + "' " +
                    "TBLPROPERTIES ('delta.enableDeletionVectors'='true')");

            env.executeSparkUpdate("INSERT INTO " + baseTable + " VALUES (1, 'aaa'), (2, 'aaa'), (3, 'bbb'), (4, 'bbb')");
            env.executeSparkUpdate("OPTIMIZE " + baseTable);
            env.executeSparkUpdate("DELETE FROM default." + baseTable + " WHERE a_int IN (2, 3)");

            env.executeSparkUpdate("CREATE TABLE default." + clonedTable +
                    " SHALLOW CLONE default." + baseTable +
                    " LOCATION 's3://" + bucketName + "/" + directoryName + clonedTable + "'");

            List<Row> expectedRows = List.of(row(1, "aaa"), row(4, "bbb"));
            assertThat(env.executeSpark("SELECT * FROM default." + clonedTable)).containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + clonedTable)).containsOnly(expectedRows);

            assertThat(getDeletionVectorType(env, clonedTable)).isEqualTo("p");
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + baseTable);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + clonedTable);
        }
    }

    @Test
    void testVacuumOnShallowCloneTable(DeltaLakeOssEnvironment env)
    {
        String bucketName = env.getBucketName();
        String baseTable = "test_dl_base_table_" + randomNameSuffix();
        String clonedTable = "test_dl_clone_table_" + randomNameSuffix();
        String directoryName = "databricks-vacuum-compatibility-test-";
        try {
            env.executeSparkUpdate("CREATE TABLE default." + baseTable +
                    " (a_int INT, b_string STRING) USING delta " +
                    "LOCATION 's3://" + bucketName + "/" + directoryName + baseTable + "'" +
                    " TBLPROPERTIES ('delta.columnMapping.mode'='name')");

            env.executeSparkUpdate("INSERT INTO default." + baseTable + " VALUES (1, 'a')");
            List<String> baseTableActiveDataFiles = getActiveDataFiles(env, baseTable);
            List<String> baseTableAllDataFiles = getFilesFromTableDirectory(env, bucketName, directoryName + baseTable);
            assertThat(baseTableActiveDataFiles).hasSize(1).isEqualTo(baseTableAllDataFiles);

            env.executeSparkUpdate("CREATE TABLE default." + clonedTable +
                    " SHALLOW CLONE default." + baseTable +
                    " LOCATION 's3://" + bucketName + "/" + directoryName + clonedTable + "'");
            env.executeSparkUpdate("INSERT INTO default." + clonedTable + " VALUES (2, 'b')");
            List<String> clonedTableV1AllDataFiles = getFilesFromTableDirectory(env, bucketName, directoryName + clonedTable);
            assertThat(clonedTableV1AllDataFiles).hasSize(1);

            env.executeSparkUpdate("UPDATE default." + clonedTable + " SET a_int = a_int + 1");
            List<String> clonedTableV2ActiveDataFiles = getActiveDataFiles(env, clonedTable);
            assertThat(clonedTableV2ActiveDataFiles).hasSize(2);
            assertThat(getFilesFromTableDirectory(env, bucketName, directoryName + clonedTable)).hasSize(3);

            List<String> toBeVacuumedDataFilesFromDryRun = getToBeVacuumedDataFilesFromDryRun(env, clonedTable);
            assertThat(toBeVacuumedDataFilesFromDryRun).hasSize(1)
                    .doesNotContainAnyElementsOf(baseTableAllDataFiles);
            assertEqualsIgnoreOrder(toBeVacuumedDataFilesFromDryRun, clonedTableV1AllDataFiles);

            executeTrinoVacuumWithZeroRetention(env, clonedTable);
            List<String> clonedTableV4ActiveDataFiles = getActiveDataFiles(env, clonedTable);
            assertEqualsIgnoreOrder(clonedTableV4ActiveDataFiles, clonedTableV2ActiveDataFiles);
            assertEqualsIgnoreOrder(getFilesFromTableDirectory(env, bucketName, directoryName + clonedTable), clonedTableV4ActiveDataFiles);

            List<Row> expectedRowsClonedTable = List.of(row(2, "a"), row(3, "b"));
            assertThat(env.executeSpark("SELECT * FROM default." + clonedTable)).containsOnly(expectedRowsClonedTable);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + clonedTable)).containsOnly(expectedRowsClonedTable);
            assertThat(env.executeSpark("SELECT * FROM default." + baseTable)).containsOnly(row(1, "a"));
            assertThat(env.executeTrino("SELECT * FROM delta.default." + baseTable)).containsOnly(row(1, "a"));
            assertEqualsIgnoreOrder(getFilesFromTableDirectory(env, bucketName, directoryName + baseTable), baseTableAllDataFiles);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS delta.default." + baseTable);
            env.executeTrinoUpdate("DROP TABLE IF EXISTS delta.default." + clonedTable);
        }
    }

    private String getDeletionVectorType(DeltaLakeOssEnvironment env, String tableName)
    {
        return (String) env.executeTrino(
                        """
                        SELECT json_extract_scalar(elem, '$.add.deletionVector.storageType') AS storage_type
                        FROM (
                            SELECT CAST(transaction AS JSON) AS json_arr
                            FROM delta.default."%s$transactions"
                            ORDER BY version
                        ) t, UNNEST(CAST(t.json_arr AS ARRAY(JSON))) AS u(elem)
                        WHERE json_extract_scalar(elem, '$.add.deletionVector.storageType') IS NOT NULL
                        LIMIT 1
                        """.formatted(tableName))
                .getOnlyValue();
    }

    @SuppressWarnings("unchecked")
    private List<String> getActiveDataFiles(DeltaLakeOssEnvironment env, String tableName)
    {
        return (List<String>) (List<?>) env.executeTrino("SELECT DISTINCT \"$path\" FROM delta.default." + tableName).column(1);
    }

    @SuppressWarnings("unchecked")
    private List<String> getToBeVacuumedDataFilesFromDryRun(DeltaLakeOssEnvironment env, String tableName)
    {
        try (Connection connection = env.createSparkConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("SET spark.databricks.delta.retentionDurationCheck.enabled = false");
            try (ResultSet resultSet = statement.executeQuery("VACUUM default." + tableName + " RETAIN 0 HOURS DRY RUN")) {
                return (List<String>) (List<?>) QueryResult.forResultSet(resultSet).column(1);
            }
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to run Spark VACUUM DRY RUN for table: " + tableName, e);
        }
    }

    private void executeTrinoVacuumWithZeroRetention(DeltaLakeOssEnvironment env, String tableName)
    {
        try (Connection connection = env.createTrinoConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("SET SESSION delta.vacuum_min_retention = '0s'");
            statement.execute("CALL delta.system.vacuum('default', '" + tableName + "', '0s')");
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to vacuum Delta table with zero retention: " + tableName, e);
        }
    }

    private List<String> getFilesFromTableDirectory(DeltaLakeOssEnvironment env, String bucketName, String directory)
    {
        return env.listObjects(directory).stream()
                .filter(key -> !key.contains("/_delta_log"))
                .map(key -> format("s3://%s/%s", bucketName, key))
                .toList();
    }
}
