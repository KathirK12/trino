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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Storage;
import io.trino.metastore.Table;
import io.trino.spi.security.PrincipalType;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
final class TestHiveSystemSchemasFilteredOut
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder().build();
    }

    @Test
    void testHiveSystemSchemasFilteredOut()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        try {
            metastore.createDatabase(Database.builder()
                    .setDatabaseName("sys")
                    .setOwnerName(Optional.of("public"))
                    .setOwnerType(Optional.of(PrincipalType.ROLE))
                    .build());
            metastore.createTable(
                    new Table(
                            "sys",
                            "version",
                            Optional.of("hive"),
                            "MANAGED_TABLE",
                            new Storage(
                                    HiveStorageFormat.ORC.toStorageFormat(),
                                    Optional.of("local:///hive/sys/version"),
                                    Optional.empty(),
                                    false,
                                    ImmutableMap.of()),
                            List.of(new Column("ver_id", HiveType.HIVE_LONG, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of(),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            metastore.createDatabase(Database.builder()
                    .setDatabaseName("information_schema")
                    .setOwnerName(Optional.of("public"))
                    .setOwnerType(Optional.of(PrincipalType.ROLE))
                    .build());
            metastore.createTable(
                    new Table(
                            "information_schema",
                            "column_privileges",
                            Optional.of("hive"),
                            "MANAGED_TABLE",
                            new Storage(
                                    HiveStorageFormat.ORC.toStorageFormat(),
                                    Optional.of("local:///hive/information_schema/column_privileges"),
                                    Optional.empty(),
                                    false,
                                    ImmutableMap.of()),
                            List.of(new Column("is_updatable", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of(),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet())
                    .contains("information_schema", getSession().getSchema().orElseThrow())
                    .doesNotContain("sys");
            assertQueryFails("SHOW TABLES FROM sys", ".*Schema 'sys' does not exist");
            assertQueryFails("DESCRIBE sys.version", ".*Schema 'sys' does not exist");
            assertQueryFails("SELECT * FROM sys.version", ".*Schema 'sys' does not exist");
            assertQueryReturnsEmptyResult("SELECT table_name FROM information_schema.tables WHERE table_schema = 'sys'");
            assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = 'sys'");

            assertThat(computeActual("SHOW TABLES FROM information_schema").getOnlyColumnAsSet())
                    .contains("tables", "columns")
                    .doesNotContain("column_privileges");
            assertQueryFails("DESCRIBE information_schema.column_privileges", ".*Table 'hive.information_schema.column_privileges' does not exist");
            assertQueryFails("SELECT * FROM information_schema.column_privileges", ".*Table 'hive.information_schema.column_privileges' does not exist");
            assertQueryReturnsEmptyResult("SELECT table_name FROM information_schema.tables WHERE table_schema = 'information_schema' AND table_name = 'column_privileges'");
            assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = 'information_schema' AND table_name = 'column_privileges'");
        }
        finally {
            if (metastore.getTable("sys", "version").isPresent()) {
                metastore.dropTable("sys", "version", false);
            }
            if (metastore.getDatabase("sys").isPresent()) {
                metastore.dropDatabase("sys", false);
            }
            if (metastore.getTable("information_schema", "column_privileges").isPresent()) {
                metastore.dropTable("information_schema", "column_privileges", false);
            }
            if (metastore.getDatabase("information_schema").isPresent()) {
                metastore.dropDatabase("information_schema", false);
            }
        }
    }
}
