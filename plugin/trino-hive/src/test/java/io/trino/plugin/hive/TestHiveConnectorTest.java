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
import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Storage;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Consumer;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestHiveConnectorTest
        extends BaseHiveConnectorTest
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createHiveQueryRunner(HiveQueryRunner.builder());
    }

    @Test
    public void testPredicatePushdownWithLambdaExpression()
    {
        String table = "test_predicate_pushdown_" + randomNameSuffix();

        assertUpdate(
                """
                CREATE TABLE %s (v, k)
                WITH (partitioned_by = ARRAY['k'])
                AS (VALUES ('value', 'key'))
                """.formatted(table),
                1);

        try {
            assertQuery(
                    """
                    SELECT *
                    FROM %s
                    WHERE k = 'key' AND regexp_replace(v, '(.*)', x -> x[1]) IS NOT NULL
                    """.formatted(table),
                    "VALUES ('value', 'key')");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testAvroSchemaLiteral()
    {
        String table = "test_avro_schema_literal_" + randomNameSuffix();
        String schemaLiteral =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "avro_literal_table",
                  "type": "record",
                  "fields": [
                    { "name": "string_col", "type": "string" },
                    { "name": "int_col", "type": "int" }
                  ]
                }
                """;

        assertUpdate("CREATE TABLE %s (string_col varchar, int_col int) WITH (format = 'AVRO', avro_schema_literal = '%s')".formatted(table, schemaLiteral));
        try {
            assertUpdate("INSERT INTO %s VALUES ('some text', 123042)".formatted(table), 1);
            assertQuery("SELECT string_col, int_col FROM " + table, "VALUES ('some text', 123042)");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testAvroInvalidUnionDefaults()
            throws Exception
    {
        String table = "test_avro_invalid_union_default_" + randomNameSuffix();
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        Location tempDir = Location.of("local:///temp_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("data");
        Location schemaLocation = tempDir.appendPath("invalid_default.avsc");
        fileSystem.createDirectory(tableDir);
        try {
            try (OutputStream out = fileSystem.newOutputFile(tableDir.appendPath("data.avro")).create()) {
                Resources.copy(Resources.getResource("avro/invalid_default.avro"), out);
            }
            try (OutputStream out = fileSystem.newOutputFile(schemaLocation).create()) {
                Resources.copy(Resources.getResource("avro/invalid_default.avsc"), out);
            }

            assertUpdate(
                    """
                    CREATE TABLE %s (valid varchar, invalid varchar)
                    WITH (
                        format = 'AVRO',
                        avro_schema_url = '%s',
                        external_location = '%s'
                    )
                    """.formatted(table, schemaLocation, tableDir));
            try {
                assertQuery(
                        "SELECT valid, invalid FROM " + table,
                        "VALUES ('valid', 'invalid'), (NULL, NULL)");
            }
            finally {
                assertUpdate("DROP TABLE " + table);
            }
        }
        finally {
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testIgnoreAbsentPartitions()
            throws Exception
    {
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Session ignoreAbsentSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "ignore_absent_partitions", "true")
                .build();
        Session failOnAbsentSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "ignore_absent_partitions", "false")
                .build();

        Location tempDir = Location.of("local:///temp_absent_" + UUID.randomUUID());
        Location partitionedDir = tempDir.appendPath("partitioned");
        Location existingPartition = tempDir.appendPath("p_regionkey=1");
        Location absentPartition = tempDir.appendPath("p_regionkey=9999");
        Location unpartitionedDir = tempDir.appendPath("unpartitioned");
        fileSystem.createDirectory(partitionedDir);
        fileSystem.createDirectory(existingPartition);
        try (OutputStream out = fileSystem.newOutputFile(existingPartition.appendPath("data.txt")).create()) {
            out.write("10\n20\n30\n".getBytes(UTF_8));
        }
        fileSystem.createDirectory(absentPartition);
        fileSystem.createDirectory(unpartitionedDir);

        String partitionedTable = "test_ignore_absent_partitions_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_absent_" + randomNameSuffix();
        try {
            assertUpdate(
                    """
                    CREATE TABLE %s (n_nationkey bigint, p_regionkey bigint)
                    WITH (format = 'TEXTFILE', external_location = '%s', partitioned_by = ARRAY['p_regionkey'])
                    """.formatted(partitionedTable, partitionedDir));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['p_regionkey'], ARRAY['1'], '%s')".formatted(
                    schema,
                    partitionedTable,
                    existingPartition));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['p_regionkey'], ARRAY['9999'], '%s')".formatted(
                    schema,
                    partitionedTable,
                    absentPartition));

            fileSystem.deleteDirectory(absentPartition);

            assertQueryFails(failOnAbsentSession, "SELECT count(*) FROM " + partitionedTable, "Partition location does not exist: .*");
            assertQuery(ignoreAbsentSession, "SELECT count(*) FROM " + partitionedTable, "VALUES 3");

            assertUpdate("CREATE TABLE %s (col integer) WITH (external_location = '%s')".formatted(
                    unpartitionedTable,
                    unpartitionedDir));
            fileSystem.deleteDirectory(unpartitionedDir);

            assertQueryFails(failOnAbsentSession, "SELECT count(*) FROM " + unpartitionedTable, "Partition location does not exist: .*");
            assertQueryFails(ignoreAbsentSession, "SELECT count(*) FROM " + unpartitionedTable, "Partition location does not exist: .*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + partitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testRegisterAndUnregisterPartitionValidation()
            throws Exception
    {
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_register_validation_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("table");
        Location firstPartition = tableDir.appendPath("part=first");
        fileSystem.createDirectory(firstPartition);

        String tableName = "test_register_validation_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_for_register_" + randomNameSuffix();
        String viewName = "test_view_for_register_" + randomNameSuffix();
        try {
            assertUpdate(format(
                    "CREATE TABLE %s (dummy_col int, part varchar) WITH (partitioned_by = ARRAY['part'])",
                    tableName));
            assertUpdate(format("INSERT INTO %s VALUES (1, 'first')", tableName), 1);

            assertQueryFails(
                    format("CALL system.unregister_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'])", schema, randomNameSuffix()),
                    "Table '.*' not found");
            assertQueryFails(
                    format("CALL system.register_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'], '%s')", schema, randomNameSuffix(), firstPartition),
                    "Table '.*' not found");
            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'])", schema, tableName),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'], '%s')", schema, tableName, firstPartition),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, tableName, firstPartition),
                    "Partition \\[part=first\\] is already registered with location .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['missing'], '%s/non_existing')", schema, tableName, firstPartition),
                    "Partition location does not exist: .*");

            assertUpdate("CREATE TABLE " + unpartitionedTable + " (val int)");
            assertUpdate("CREATE VIEW " + viewName + " AS SELECT dummy_col, part FROM " + tableName);

            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])", schema, unpartitionedTable),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, unpartitionedTable, firstPartition),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])", schema, viewName),
                    "Table is a view: .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, viewName, firstPartition),
                    "Table is a view: .*");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + viewName);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testSymlinkTextInputFormat()
            throws Exception
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_symlink_" + UUID.randomUUID());

        String textSymlinkTable = "test_symlink_text_" + randomNameSuffix();
        String missingTargetSymlinkTable = "test_symlink_missing_" + randomNameSuffix();
        String parquetSourceTable = "test_symlink_parquet_src_" + randomNameSuffix();
        String parquetSymlinkTable = "test_symlink_parquet_" + randomNameSuffix();
        try {
            // Unpartitioned TEXTFILE symlink table pointing to files in multiple parent directories,
            // ignoring unlisted files in those directories and hidden _SUCCESS manifest files
            Location dataDir1 = tempDir.appendPath("text_data_1");
            Location dataDir2 = tempDir.appendPath("text_data_2");
            Location symlinkDir = tempDir.appendPath("text_symlink");
            fileSystem.createDirectory(dataDir1);
            fileSystem.createDirectory(dataDir2);
            fileSystem.createDirectory(symlinkDir);
            Location file1 = dataDir1.appendPath("part1.txt");
            Location file2 = dataDir2.appendPath("part2.txt");
            Location unlistedInvalidFile = dataDir1.appendPath("unlisted_invalid.txt");
            try (OutputStream out = fileSystem.newOutputFile(file1).create()) {
                out.write("1\u0001alpha\n2\u0001beta\n".getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(file2).create()) {
                out.write("3\u0001gamma\n".getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(unlistedInvalidFile).create()) {
                out.write("not_an_int\u0001must_not_be_read\n".getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(symlinkDir.appendPath("manifest.txt")).create()) {
                out.write((file1 + "\n" + file2 + "\n").getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(symlinkDir.appendPath("_SUCCESS")).create()) {
                out.write("invalid_location_must_be_ignored\n".getBytes(UTF_8));
            }

            StorageFormat textSymlinkFormat = StorageFormat.create(
                    HiveStorageFormat.TEXTFILE.getSerde(),
                    "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat",
                    HiveStorageFormat.TEXTFILE.getOutputFormat());
            metastore.createTable(
                    new Table(
                            schema,
                            textSymlinkTable,
                            Optional.of("hive"),
                            "EXTERNAL_TABLE",
                            new Storage(textSymlinkFormat, Optional.of(symlinkDir.toString()), Optional.empty(), false, ImmutableMap.of()),
                            List.of(
                                    new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of("EXTERNAL", "TRUE"),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            assertQuery("SELECT id, val FROM " + textSymlinkTable, "VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");

            // Manifest referencing a non-existent file fails with a diagnostic error
            Location missingSymlinkDir = tempDir.appendPath("missing_symlink");
            fileSystem.createDirectory(missingSymlinkDir);
            Location nonExistentFile = dataDir1.appendPath("does_not_exist.txt");
            try (OutputStream out = fileSystem.newOutputFile(missingSymlinkDir.appendPath("manifest.txt")).create()) {
                out.write((file1 + "\n" + nonExistentFile + "\n").getBytes(UTF_8));
            }
            metastore.createTable(
                    new Table(
                            schema,
                            missingTargetSymlinkTable,
                            Optional.of("hive"),
                            "EXTERNAL_TABLE",
                            new Storage(textSymlinkFormat, Optional.of(missingSymlinkDir.toString()), Optional.empty(), false, ImmutableMap.of()),
                            List.of(
                                    new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of("EXTERNAL", "TRUE"),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            assertQueryFails("SELECT id, val FROM " + missingTargetSymlinkTable, ".*contains non-existent path: .*does_not_exist\\.txt.*");

            // Parquet symlink table pointing to all Trino-written Parquet files
            Location parquetSymlinkDir = tempDir.appendPath("parquet_symlink");
            fileSystem.createDirectory(parquetSymlinkDir);
            assertUpdate(format("CREATE TABLE %s (id int, val varchar) WITH (format = 'PARQUET')", parquetSourceTable));
            assertUpdate(format("INSERT INTO %s VALUES (10, 'ten'), (20, 'twenty')", parquetSourceTable), 2);
            Location parquetDir = Location.of(metastore.getTable(schema, parquetSourceTable).orElseThrow().getStorage().getLocation());
            StringBuilder parquetManifest = new StringBuilder();
            var parquetFiles = fileSystem.listFiles(parquetDir);
            while (parquetFiles.hasNext()) {
                Location candidate = parquetFiles.next().location();
                if (candidate.parentDirectory().equals(parquetDir) && !candidate.fileName().startsWith(".") && !candidate.fileName().startsWith("_")) {
                    parquetManifest.append(candidate).append('\n');
                }
            }
            assertThat(parquetManifest).isNotEmpty();
            try (OutputStream out = fileSystem.newOutputFile(parquetSymlinkDir.appendPath("manifest")).create()) {
                out.write(parquetManifest.toString().getBytes(UTF_8));
            }

            StorageFormat parquetSymlinkFormat = StorageFormat.create(
                    HiveStorageFormat.PARQUET.getSerde(),
                    "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat",
                    HiveStorageFormat.PARQUET.getOutputFormat());
            metastore.createTable(
                    new Table(
                            schema,
                            parquetSymlinkTable,
                            Optional.of("hive"),
                            "EXTERNAL_TABLE",
                            new Storage(parquetSymlinkFormat, Optional.of(parquetSymlinkDir.toString()), Optional.empty(), false, ImmutableMap.of()),
                            List.of(
                                    new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of("EXTERNAL", "TRUE"),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            assertQuery("SELECT id, val FROM " + parquetSymlinkTable, "VALUES (10, 'ten'), (20, 'twenty')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + parquetSymlinkTable);
            assertUpdate("DROP TABLE IF EXISTS " + parquetSourceTable);
            assertUpdate("DROP TABLE IF EXISTS " + missingTargetSymlinkTable);
            assertUpdate("DROP TABLE IF EXISTS " + textSymlinkTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testQueryDeltaLakeTableRejected()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();
        String tableName = "test_delta_table_rejected_" + randomNameSuffix();
        metastore.createTable(
                new Table(
                        schema,
                        tableName,
                        Optional.of("hive"),
                        "MANAGED_TABLE",
                        new Storage(
                                HiveStorageFormat.PARQUET.toStorageFormat(),
                                Optional.of("local:///hive/" + schema + "/" + tableName),
                                Optional.empty(),
                                false,
                                ImmutableMap.of()),
                        List.of(new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of())),
                        List.of(),
                        ImmutableMap.of("spark.sql.sources.provider", "DELTA"),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty()),
                PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));
        try {
            assertQueryFails(
                    "SELECT * FROM " + tableName,
                    format("Cannot query Delta Lake table '%s\\.%s'", schema, tableName));
        }
        finally {
            metastore.dropTable(schema, tableName, false);
        }
    }

    @Test
    public void testSyncPartitionMetadata()
            throws Exception
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_sync_partition_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("table");
        Location urlEncodedDir = tempDir.appendPath("url_encoded");
        Location externalPartitionDir = tempDir.appendPath("unconventional_partition");
        fileSystem.createDirectory(tableDir);
        fileSystem.createDirectory(urlEncodedDir);
        fileSystem.createDirectory(externalPartitionDir);

        String sourceTable = "test_sync_partition_src_" + randomNameSuffix();
        String tableName = "test_sync_partition_" + randomNameSuffix();
        String urlEncodedMirror = "test_sync_partition_url_mirror_" + randomNameSuffix();
        String unpartitionedTable = "test_sync_unpartitioned_" + randomNameSuffix();
        try {
            // Produce one valid ORC data file via Trino, then populate external partition directories outside the metastore directory
            assertUpdate(format("CREATE TABLE %s (payload bigint) WITH (format = 'ORC')", sourceTable));
            assertUpdate(format("INSERT INTO %s VALUES (1)", sourceTable), 1);
            Location sourceDir = Location.of(metastore.getTable(schema, sourceTable).orElseThrow().getStorage().getLocation());
            byte[] orcBytes = readFirstDataFile(fileSystem, sourceDir);

            writeDataFile(fileSystem, tableDir.appendPath("col_x=a/col_y=1/data.orc"), orcBytes);
            writeDataFile(fileSystem, tableDir.appendPath("col_x=b/col_y=2/data.orc"), orcBytes);

            assertUpdate(format(
                    "CREATE TABLE %s (payload bigint, col_x varchar, col_y varchar) WITH (external_location = '%s', format = 'ORC', partitioned_by = ARRAY['col_x', 'col_y'])",
                    tableName,
                    tableDir));
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'ADD')", schema, tableName));
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('b', '2')");

            // Delete registered partition col_x=b/col_y=2 and create new/mixed-case/invalid directories on disk
            fileSystem.deleteDirectory(tableDir.appendPath("col_x=b/col_y=2"));
            writeDataFile(fileSystem, tableDir.appendPath("col_x=f/col_y=9/data.orc"), orcBytes);
            writeDataFile(fileSystem, tableDir.appendPath("COL_X=g/col_y=10/data.orc"), orcBytes);
            fileSystem.createDirectory(tableDir.appendPath("col_x=d"));
            fileSystem.createDirectory(tableDir.appendPath("col_y=3/col_x=h"));
            fileSystem.createDirectory(tableDir.appendPath("col_y=3"));
            fileSystem.createDirectory(tableDir.appendPath("xyz"));

            // ADD adds valid lowercase partition, keeps missing registered partition, ignores mixed-case and invalid dirs
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'ADD')", schema, tableName));
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('b', '2'), ('f', '9')");
            assertQueryFails(
                    "SELECT payload, col_x, col_y FROM " + tableName,
                    "Partition location does not exist: .*col_x=b/col_y=2");

            // DROP removes missing registered partition while keeping valid partitions
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'DROP')", schema, tableName));
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('f', '9')");
            assertQuery("SELECT payload, col_x, col_y FROM " + tableName, "VALUES (1, 'a', '1'), (1, 'f', '9')");

            // FULL with case_sensitive=false adds mixed-case partition and drops newly missing partition
            fileSystem.deleteDirectory(tableDir.appendPath("col_x=f/col_y=9"));
            writeDataFile(fileSystem, tableDir.appendPath("COL_X=UPPER/COL_Y=12/data.orc"), orcBytes);
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'FULL', false)", schema, tableName));
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('g', '10'), ('UPPER', '12')");
            assertQuery("SELECT payload, col_x, col_y FROM " + tableName, "VALUES (1, 'a', '1'), (1, 'g', '10'), (1, 'UPPER', '12')");

            // Non-canonical registered partition outside table root is ignored (never dropped) by sync_partition_metadata
            writeDataFile(fileSystem, externalPartitionDir.appendPath("data.orc"), orcBytes);
            assertUpdate(format("CALL system.register_partition('%s', '%s', ARRAY['col_x', 'col_y'], ARRAY['ext', '99'], '%s')", schema, tableName, externalPartitionDir));
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'FULL', false)", schema, tableName));
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('g', '10'), ('UPPER', '12'), ('ext', '99')");
            assertUpdate(format("CALL system.unregister_partition('%s', '%s', ARRAY['col_x', 'col_y'], ARRAY['ext', '99'])", schema, tableName));
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('g', '10'), ('UPPER', '12')");

            // Conflicting mixed-case directory colliding with an existing registered partition fails without modifying partitions
            writeDataFile(fileSystem, tableDir.appendPath("COL_X=a/cOl_y=1/data.orc"), orcBytes);
            assertQueryFails(
                    format("CALL system.sync_partition_metadata('%s', '%s', 'ADD', false)", schema, tableName),
                    "Could not write partition schema");
            assertQuery(format("SELECT col_x, col_y FROM \"%s$partitions\"", tableName), "VALUES ('a', '1'), ('g', '10'), ('UPPER', '12')");

            // URL-encoded partition values (colons encoded as %3A) across ADD and DROP
            writeDataFile(fileSystem, urlEncodedDir.appendPath("col_date=2022-01-17/col_time=20%3A00%3A12/data.orc"), orcBytes);
            writeDataFile(fileSystem, urlEncodedDir.appendPath("col_date=2022-01-18/col_time=10%3A40%3A16/data.orc"), orcBytes);
            assertUpdate(format(
                    "CREATE TABLE %s (payload bigint, col_date varchar, col_time varchar) WITH (external_location = '%s', format = 'ORC', partitioned_by = ARRAY['col_date', 'col_time'])",
                    urlEncodedMirror,
                    urlEncodedDir));
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'ADD')", schema, urlEncodedMirror));
            assertQuery(format("SELECT col_date, col_time FROM \"%s$partitions\"", urlEncodedMirror), "VALUES ('2022-01-17', '20:00:12'), ('2022-01-18', '10:40:16')");
            fileSystem.deleteDirectory(urlEncodedDir.appendPath("col_date=2022-01-17/col_time=20%3A00%3A12"));
            assertUpdate(format("CALL system.sync_partition_metadata('%s', '%s', 'DROP')", schema, urlEncodedMirror));
            assertQuery(format("SELECT col_date, col_time FROM \"%s$partitions\"", urlEncodedMirror), "VALUES ('2022-01-18', '10:40:16')");

            // Argument and table validation
            assertUpdate("CREATE TABLE " + unpartitionedTable + " (val int)");
            assertQueryFails(
                    format("CALL system.sync_partition_metadata('%s', '%s', 'INVALID')", schema, tableName),
                    "Invalid partition metadata sync mode: INVALID");
            assertQueryFails("CALL system.sync_partition_metadata(NULL, 'page_views', 'ADD')", "schema_name cannot be null");
            assertQueryFails("CALL system.sync_partition_metadata('web', NULL, 'ADD')", "table_name cannot be null");
            assertQueryFails("CALL system.sync_partition_metadata('web', 'page_views', NULL)", "mode cannot be null");
            assertQueryFails(
                    format("CALL system.sync_partition_metadata('%s', '%s', 'ADD')", schema, unpartitionedTable),
                    "Table is not partitioned: .*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + urlEncodedMirror);
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testDropSchemaFilesAndTransactions()
            throws Exception
    {
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        Location catalogDir = Location.of(getConnectorService(getQueryRunner(), FileHiveMetastoreConfig.class).getCatalogDirectory());
        Location tempDir = Location.of("local:///temp_drop_schema_" + UUID.randomUUID());
        Location externalTableDir = tempDir.appendPath("external_table");
        fileSystem.createDirectory(externalTableDir);
        String emptySchema = "test_drop_empty_" + randomNameSuffix();
        String externalFileSchema = "test_drop_ext_file_" + randomNameSuffix();
        String externalDirSchema = "test_drop_ext_dir_" + randomNameSuffix();
        String txEmptySchema = "test_drop_tx_empty_" + randomNameSuffix();
        String txExternalSchema = "test_drop_tx_ext_" + randomNameSuffix();
        try {
            // Empty schema location causes shouldDeleteDatabaseData=true (FileHiveMetastore removes schema metadata dir)
            Location emptyDir = tempDir.appendPath(emptySchema);
            fileSystem.createDirectory(emptyDir);
            assertUpdate(format("CREATE SCHEMA %s WITH (location = '%s')", emptySchema, emptyDir));
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(emptySchema)).orElse(false)).isTrue();
            assertUpdate(format("CREATE TABLE %s.t (col1 int) WITH (external_location = '%s')", emptySchema, externalTableDir));
            assertQueryFails("DROP SCHEMA " + emptySchema, format(".*Cannot drop non-empty schema '%s'", emptySchema));
            assertUpdate(format("DROP TABLE %s.t", emptySchema));
            assertUpdate("DROP SCHEMA " + emptySchema);
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(emptySchema)).orElse(false)).isFalse();

            // External file in subdirectory causes shouldDeleteDatabaseData=false (preserves dir and external file)
            Location extFileDir = tempDir.appendPath(externalFileSchema);
            Location extFile = extFileDir.appendPath("subdir/external-file");
            fileSystem.createDirectory(extFile.parentDirectory());
            writeDataFile(fileSystem, extFile, new byte[0]);
            assertUpdate(format("CREATE SCHEMA %s WITH (location = '%s')", externalFileSchema, extFileDir));
            assertUpdate("DROP SCHEMA " + externalFileSchema);
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(externalFileSchema)).orElse(false)).isTrue();
            assertThat(fileSystem.newInputFile(extFile).exists()).isTrue();

            // Empty external subdirectory causes shouldDeleteDatabaseData=false (preserves dir and subdirectory)
            Location extSubdirRoot = tempDir.appendPath(externalDirSchema);
            Location extSubdir = extSubdirRoot.appendPath("external-subdir");
            fileSystem.createDirectory(extSubdir);
            assertUpdate(format("CREATE SCHEMA %s WITH (location = '%s')", externalDirSchema, extSubdirRoot));
            assertUpdate("DROP SCHEMA " + externalDirSchema);
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(externalDirSchema)).orElse(false)).isTrue();
            assertThat(fileSystem.directoryExists(extSubdir).orElse(false)).isTrue();

            // Explicit transaction ROLLBACK preserves empty schema & metadata dir; COMMIT deletes it
            Location txEmptyDir = tempDir.appendPath(txEmptySchema);
            fileSystem.createDirectory(txEmptyDir);
            assertUpdate(format("CREATE SCHEMA %s WITH (location = '%s')", txEmptySchema, txEmptyDir));
            assertThatThrownBy(() -> newTransaction().execute(getSession(), (Consumer<Session>) txSession -> {
                assertUpdate(txSession, "DROP SCHEMA " + txEmptySchema);
                throw new RuntimeException("force rollback");
            })).hasMessage("force rollback");
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(txEmptySchema)).orElse(false)).isTrue();
            assertUpdate(format("CREATE TABLE %s.check_table (i int) WITH (external_location = '%s')", txEmptySchema, externalTableDir));
            assertUpdate(format("DROP TABLE %s.check_table", txEmptySchema));
            newTransaction().execute(getSession(), txSession -> {
                assertUpdate(txSession, "DROP SCHEMA " + txEmptySchema);
            });
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(txEmptySchema)).orElse(false)).isFalse();

            // Explicit transaction ROLLBACK and COMMIT preserve external files and pass deleteData=false on commit
            Location txExtDir = tempDir.appendPath(txExternalSchema);
            Location txExtFile = txExtDir.appendPath("external-file");
            fileSystem.createDirectory(txExtDir);
            writeDataFile(fileSystem, txExtFile, new byte[0]);
            assertUpdate(format("CREATE SCHEMA %s WITH (location = '%s')", txExternalSchema, txExtDir));
            assertThatThrownBy(() -> newTransaction().execute(getSession(), (Consumer<Session>) txSession -> {
                assertUpdate(txSession, "DROP SCHEMA " + txExternalSchema);
                throw new RuntimeException("force rollback");
            })).hasMessage("force rollback");
            assertThat(fileSystem.newInputFile(txExtFile).exists()).isTrue();
            assertUpdate(format("CREATE TABLE %s.check_table (i int) WITH (external_location = '%s')", txExternalSchema, externalTableDir));
            assertUpdate(format("DROP TABLE %s.check_table", txExternalSchema));
            newTransaction().execute(getSession(), txSession -> {
                assertUpdate(txSession, "DROP SCHEMA " + txExternalSchema);
            });
            assertThat(fileSystem.directoryExists(catalogDir.appendPath(txExternalSchema)).orElse(false)).isTrue();
            assertThat(fileSystem.newInputFile(txExtFile).exists()).isTrue();
        }
        finally {
            for (String schemaName : List.of(emptySchema, externalFileSchema, externalDirSchema, txEmptySchema, txExternalSchema)) {
                assertUpdate("DROP SCHEMA IF EXISTS " + schemaName + " CASCADE");
            }
            fileSystem.deleteDirectory(tempDir);
        }
    }

    private static byte[] readFirstDataFile(TrinoFileSystem fileSystem, Location directory)
            throws Exception
    {
        var files = fileSystem.listFiles(directory);
        while (files.hasNext()) {
            Location candidate = files.next().location();
            if (candidate.parentDirectory().equals(directory) && !candidate.fileName().startsWith(".") && !candidate.fileName().startsWith("_")) {
                try (InputStream in = fileSystem.newInputFile(candidate).newStream()) {
                    return in.readAllBytes();
                }
            }
        }
        throw new AssertionError("No data file found in " + directory);
    }

    private static void writeDataFile(TrinoFileSystem fileSystem, Location file, byte[] content)
            throws Exception
    {
        fileSystem.createDirectory(file.parentDirectory());
        try (OutputStream out = fileSystem.newOutputFile(file).create()) {
            out.write(content);
        }
    }
}
