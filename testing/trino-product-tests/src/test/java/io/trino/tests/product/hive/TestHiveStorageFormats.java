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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.trino.testing.containers.HdfsClient;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.io.Resources.getResource;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.hive.HiveTimestampPrecision.MICROSECONDS;
import static io.trino.tests.product.hive.HiveTimestampPrecision.MILLISECONDS;
import static io.trino.tests.product.hive.HiveTimestampPrecision.NANOSECONDS;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;
import static java.util.Collections.nCopies;
import static java.util.Comparator.comparingInt;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke tests for Hive storage format interoperability between Trino and Hive.
 */
@ProductTest
@RequiresEnvironment(HiveStorageFormatsEnvironment.class)
@TestGroup.StorageFormats
class TestHiveStorageFormats
{
    private static final List<TimestampAndPrecision> TIMESTAMPS_FROM_HIVE = List.of(
            timestampAndPrecision(
                    "1967-01-02 12:01:00.111901001", // pre-epoch: rounds up in millis and down in micros
                    "1967-01-02 12:01:00.112",
                    "1967-01-02 12:01:00.111901",
                    "1967-01-02 12:01:00.111901001"),
            timestampAndPrecision(
                    "2027-01-02 12:01:00.1110019", // post-epoch: rounds down in millis and up in micros
                    "2027-01-02 12:01:00.111",
                    "2027-01-02 12:01:00.111002",
                    "2027-01-02 12:01:00.111001900"));

    static Stream<String> columnarFormats()
    {
        return Stream.of("ORC", "PARQUET");
    }

    static Stream<StorageFormat> columnarStorageFormats()
    {
        return Stream.of(
                storageFormat("ORC", ImmutableMap.of("hive.orc_optimized_writer_validate", "true")),
                storageFormat("PARQUET", ImmutableMap.of("hive.parquet_optimized_writer_validation_percentage", "100")));
    }

    static Stream<StorageFormat> allStorageFormats()
    {
        return Stream.of(
                storageFormat("ORC", ImmutableMap.of("hive.orc_optimized_writer_validate", "true")),
                storageFormat("PARQUET", ImmutableMap.of("hive.parquet_optimized_writer_validation_percentage", "100")),
                storageFormat("RCBINARY", ImmutableMap.of("hive.rcfile_optimized_writer_validate", "true")),
                storageFormat("RCTEXT", ImmutableMap.of("hive.rcfile_optimized_writer_validate", "true")),
                storageFormat("SEQUENCEFILE", ImmutableMap.of()),
                storageFormat("TEXTFILE", ImmutableMap.of()),
                storageFormat("AVRO", ImmutableMap.of()));
    }

    static Stream<Arguments> coercionFormats()
    {
        return Stream.of(
                Arguments.of("ORC", "STORED AS ORC", true),
                Arguments.of("PARQUET", "STORED AS PARQUET", false),
                Arguments.of("TEXTFILE", "ROW FORMAT DELIMITED FIELDS TERMINATED BY '|' STORED AS TEXTFILE", true),
                Arguments.of("RCTEXT", "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.columnar.ColumnarSerDe' STORED AS RCFILE", true),
                Arguments.of("RCBINARY", "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe' STORED AS RCFILE", false),
                Arguments.of("SEQUENCEFILE", "STORED AS SEQUENCEFILE", true),
                Arguments.of("AVRO", "STORED AS AVRO", false));
    }

    @Test
    void testOrcTableCreatedInTrino(HiveStorageFormatsEnvironment env)
    {
        env.executeTrinoUpdate("CREATE TABLE orc_table_created_in_trino WITH (format='ORC') AS SELECT 42 a");
        try {
            assertThat(env.executeHive("SELECT * FROM orc_table_created_in_trino"))
                    .containsOnly(row(42));
            // Hive 3.1 validates (`org.apache.orc.impl.ReaderImpl#ensureOrcFooter`) ORC footer only when loading it from the cache, so when querying *second* time.
            assertThat(env.executeHive("SELECT * FROM orc_table_created_in_trino"))
                    .containsOnly(row(42));
            assertThat(env.executeHive("SELECT * FROM orc_table_created_in_trino WHERE a < 43"))
                    .containsOnly(row(42));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS orc_table_created_in_trino");
        }
    }

    @ParameterizedTest
    @MethodSource("columnarFormats")
    void testNestedFieldsWrittenByHive(String format, HiveStorageFormatsEnvironment env)
    {
        testNestedFields(format, WriterEngine.HIVE, env);
    }

    @ParameterizedTest
    @MethodSource("columnarFormats")
    void testNestedFieldsWrittenByTrino(String format, HiveStorageFormatsEnvironment env)
    {
        testNestedFields(format, WriterEngine.TRINO, env);
    }

    private void testNestedFields(String format, WriterEngine writer, HiveStorageFormatsEnvironment env)
    {
        String tableName = "test_nested_fields_written_by_" + writer.name().toLowerCase(ENGLISH);
        env.executeTrinoUpdate("DROP TABLE IF EXISTS " + tableName);
        env.executeTrinoUpdate("CREATE TABLE " + tableName + " (" +
                "  r row(a int), " +
                "  rr row(r row(a int)), " +
                "  ra row(a array(int)), " +
                "  dummy varchar) WITH (format='" + format + "')");
        try {
            switch (writer) {
                case HIVE -> {
                    ensureDummyExists(env);
                    env.executeHiveUpdate("INSERT INTO " + tableName + " SELECT " +
                            "named_struct('a', 42), " +
                            "named_struct('r', named_struct('a', 43)), " +
                            "named_struct('a', array(11, 22, 33)), " +
                            "'dummy value' " +
                            "FROM dummy");
                }
                case TRINO -> env.executeTrinoUpdate("INSERT INTO " + tableName + " VALUES (" +
                        "row(42), " +
                        "row(row(43)), " +
                        "row(ARRAY[11, 22, 33]), " +
                        "'dummy value')");
            }

            assertThat(env.executeTrino("SELECT r.a, rr.r.a, ra.a[2], dummy FROM " + tableName + " WHERE r.a = 42 AND rr.r.a = 43 AND ra.a[2] = 22"))
                    .containsOnly(row(42, 43, 22, "dummy value"));

            if (writer != WriterEngine.HIVE) {
                QueryResult queryResult = env.executeHive("SELECT * FROM " + tableName);
                assertThat(queryResult)
                        .containsOnly(row(
                                "{\"a\":42}",
                                "{\"r\":{\"a\":43}}",
                                "{\"a\":[11,22,33]}",
                                "dummy value"));
            }
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testOrcStructsWithNonLowercaseFields(HiveStorageFormatsEnvironment env)
    {
        String tableName = "orc_structs_with_non_lowercase";

        ensureDummyExists(env);
        env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        try {
            env.executeHiveUpdate(format(
                    "CREATE TABLE %s (" +
                            "   c_bigint BIGINT," +
                            "   c_struct struct<testCustId:string, requestDate:string>)" +
                            "STORED AS ORC ",
                    tableName));

            env.executeHiveUpdate(format(
                    "INSERT INTO %s"
                            + " SELECT"
                            + "   1,"
                            + "   named_struct('testCustId', '1234', 'requestDate', 'some day')"
                            + " FROM dummy",
                    tableName));

            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.projection_pushdown_enabled = true");
                assertThat(session.executeQuery("SELECT c_struct.testCustId, c_struct.requestDate FROM " + tableName))
                        .containsOnly(row("1234", "some day"));
                assertThat(session.executeQuery("SELECT c_struct.testcustid, c_struct.requestdate FROM " + tableName))
                        .containsOnly(row("1234", "some day"));
            });

            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.projection_pushdown_enabled = false");
                assertThat(session.executeQuery("SELECT c_struct.testCustId, c_struct.requestDate FROM " + tableName))
                        .containsOnly(row("1234", "some day"));
                assertThat(session.executeQuery("SELECT c_struct.testcustid, c_struct.requestdate FROM " + tableName))
                        .containsOnly(row("1234", "some day"));
            });
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @ParameterizedTest
    @MethodSource("columnarStorageFormats")
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testStructTimestampsFromHive(StorageFormat format, HiveStorageFormatsEnvironment env)
    {
        String tableName = createStructTimestampTable("hive_struct_timestamp", format, env);
        try {
            ensureDummyExists(env);

            for (TimestampAndPrecision entry : TIMESTAMPS_FROM_HIVE) {
                env.executeHiveUpdate(format(
                        "INSERT INTO %1$s"
                                + " SELECT"
                                + "   %3$s,"
                                + "   array(%2$s),"
                                + "   map(%2$s, %2$s),"
                                + "   named_struct('col', %2$s),"
                                + "   array(map(%2$s, named_struct('col', array(%2$s))))"
                                + " FROM dummy",
                        tableName,
                        format("TIMESTAMP '%s'", entry.getWriteValue()),
                        entry.getId()));
            }

            assertStructTimestamps(tableName, TIMESTAMPS_FROM_HIVE, env);
        }
        finally {
            env.executeTrinoUpdate(format("DROP TABLE IF EXISTS %s", tableName));
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("coercionFormats")
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testHiveColumnCoercionAcrossFormats(String formatName, String hiveStorageClause, boolean testStringToInt, HiveStorageFormatsEnvironment env)
    {
        String tableName = "test_hive_coercion_" + formatName.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
        env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        try {
            if (testStringToInt) {
                env.executeHiveUpdate("CREATE TABLE %s (c_int INT, c_str STRING) %s".formatted(tableName, hiveStorageClause));
                env.executeHiveUpdate("INSERT INTO %s VALUES (42, '123')".formatted(tableName));
                env.executeHiveUpdate("ALTER TABLE %s CHANGE c_int c_int BIGINT".formatted(tableName));
                env.executeHiveUpdate("ALTER TABLE %s CHANGE c_str c_str INT".formatted(tableName));

                assertThat(env.executeTrino("SELECT c_int, c_str FROM hive.default." + tableName))
                        .containsOnly(row(42L, 123));
            }
            else {
                env.executeHiveUpdate("CREATE TABLE %s (c_int INT, c_double DOUBLE) %s".formatted(tableName, hiveStorageClause));
                env.executeHiveUpdate("INSERT INTO %s VALUES (42, 0.5)".formatted(tableName));
                env.executeHiveUpdate("ALTER TABLE %s CHANGE c_int c_int BIGINT".formatted(tableName));

                assertThat(env.executeTrino("SELECT c_int, c_double FROM hive.default." + tableName))
                        .containsOnly(row(42L, 0.5));
            }
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @ParameterizedTest
    @MethodSource("allStorageFormats")
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testTimestampCreatedFromHiveAcrossFormats(StorageFormat format, HiveStorageFormatsEnvironment env)
    {
        String tableName = createTestTable("timestamps_from_hive", format, "(id INTEGER, ts TIMESTAMP)", env);
        try {
            if ("AVRO".equals(format.getName())) {
                // Avro timestamp-millis stores millisecond precision only (Hive truncates sub-millisecond digits on write)
                env.executeHiveUpdate(format("INSERT INTO %s VALUES (0, '1967-01-02 12:01:00.111')", tableName));
                env.executeHiveUpdate(format("INSERT INTO %s VALUES (1, '2027-01-02 12:01:00.111')", tableName));
                env.executeTrinoInSession(session -> {
                    session.executeUpdate("SET SESSION hive.timestamp_precision = 'MILLISECONDS'");
                    assertThat(session.executeQuery(format("SELECT id, CAST(ts AS VARCHAR) FROM %s ORDER BY id", tableName)))
                            .containsExactlyInOrder(
                                    row(0, "1967-01-02 12:01:00.111"),
                                    row(1, "2027-01-02 12:01:00.111"));
                });
                return;
            }

            for (TimestampAndPrecision entry : TIMESTAMPS_FROM_HIVE) {
                env.executeHiveUpdate(format("INSERT INTO %s VALUES (%s, '%s')", tableName, entry.getId(), entry.getWriteValue()));
            }

            SoftAssertions softly = new SoftAssertions();
            for (HiveTimestampPrecision precision : List.of(MILLISECONDS, MICROSECONDS, NANOSECONDS)) {
                softly.check(() -> env.executeTrinoInSession(session -> {
                    session.executeUpdate(format("SET SESSION hive.timestamp_precision = '%s'", precision.name()));
                    assertThat(session.executeQuery(format("SELECT id, CAST(ts AS VARCHAR) FROM %s ORDER BY id", tableName)))
                            .as("timestamps for %s at %s", format.getName(), precision)
                            .containsExactlyInOrder(TIMESTAMPS_FROM_HIVE.stream()
                                    .sorted(comparingInt(TimestampAndPrecision::getId))
                                    .map(e -> row(e.getId(), e.getReadValue(precision)))
                                    .toList());
                }));
            }
            softly.assertAll();
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testAvroSchemaUrlSerdeAndLongColumnType(HiveStorageFormatsEnvironment env)
            throws IOException
    {
        HdfsClient hdfsClient = env.createHdfsClient();
        String basePath = "/tmp/test_avro_schema_url_" + randomNameSuffix();
        String serdeTable = "test_avro_schema_url_serde_" + randomNameSuffix();
        String longColumnTable = "test_avro_schema_url_long_column_" + randomNameSuffix();

        String originalSchema =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "avro_serde_table",
                  "type": "record",
                  "fields": [
                    { "name": "string_col", "type": "string" },
                    { "name": "int_col", "type": "int" }
                  ]
                }
                """;
        String evolvedSchema =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "avro_serde_table",
                  "type": "record",
                  "fields": [
                    { "name": "string_col", "type": "string" },
                    { "name": "int_col", "type": "long" }
                  ]
                }
                """;

        String serdeSchemaPath = basePath + "/serde_schema.avsc";
        String longSchemaPath = basePath + "/column_with_long_type_definition_schema.avsc";
        String longDataPath = basePath + "/column_with_long_type_definition_data.avro";

        hdfsClient.createDirectory(basePath);
        hdfsClient.saveFile(serdeSchemaPath, originalSchema);
        saveResourceOnHdfs(hdfsClient, "column_with_long_type_definition_schema.avsc", longSchemaPath);
        saveResourceOnHdfs(hdfsClient, "column_with_long_type_definition_data.avro", longDataPath);

        try {
            // 1. avro.schema.url in SERDEPROPERTIES with live schema evolution on HDFS
            env.executeHiveUpdate(
                    """
                    CREATE TABLE %s
                    ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
                    WITH SERDEPROPERTIES ('avro.schema.url'='%s')
                    STORED AS
                    INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
                    OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
                    """.formatted(serdeTable, serdeSchemaPath));

            assertThat(env.executeTrino("SHOW COLUMNS FROM hive.default." + serdeTable))
                    .containsExactlyInOrder(
                            row("string_col", "varchar", "", ""),
                            row("int_col", "integer", "", ""));
            assertThatThrownBy(() -> env.executeTrinoUpdate("ALTER TABLE hive.default." + serdeTable + " ADD COLUMN new_col varchar"))
                    .hasMessageContaining("ALTER TABLE not supported when Avro schema url is set");

            env.executeHiveUpdate("INSERT INTO " + serdeTable + " VALUES ('some text', 2147483635)");
            hdfsClient.saveFile(serdeSchemaPath, evolvedSchema);
            assertThat(env.executeTrino("SHOW COLUMNS FROM hive.default." + serdeTable))
                    .containsExactlyInOrder(
                            row("string_col", "varchar", "", ""),
                            row("int_col", "bigint", "", ""));
            assertThat(env.executeTrino("SELECT * FROM hive.default." + serdeTable))
                    .containsOnly(row("some text", 2147483635L));

            // 2. 500-field Avro record exceeding Hive's 4000-character metastore column type limit
            env.executeTrinoUpdate(
                    "CREATE TABLE hive.default." + longColumnTable + " (dummy_col VARCHAR)" +
                            " WITH (format = 'AVRO', avro_schema_url = '" + longSchemaPath + "')");
            env.executeHiveUpdate("LOAD DATA INPATH '" + longDataPath + "' INTO TABLE " + longColumnTable);

            assertThat(env.executeTrino("SELECT column_name FROM information_schema.columns WHERE table_name = '" + longColumnTable + "'"))
                    .containsOnly(row("string_col"), row("long_record"));
            assertThat(env.executeTrino(
                    """
                    SELECT
                      string_col,
                      long_record.record_field,
                      long_record.record_field422,
                      regexp_replace(json_format(CAST(long_record AS json)), '(?s)^.*(.{29})$', '... $1')
                    FROM hive.default.%s
                    """.formatted(longColumnTable)))
                    .containsOnly(row(
                            "string_col val",
                            "val",
                            "val422",
                            "... \",\"record_field499\":\"val499\"}"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + serdeTable);
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + longColumnTable);
            hdfsClient.delete(basePath);
        }
    }

    private static void saveResourceOnHdfs(HdfsClient hdfsClient, String resource, String location)
            throws IOException
    {
        hdfsClient.delete(location);
        try (InputStream inputStream = getResource(Path.of("io/trino/tests/product/hive/data/avro/", resource).toString()).openStream()) {
            hdfsClient.saveFile(location, inputStream.readAllBytes());
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testAvroSchemaLiteralFromHive(HiveStorageFormatsEnvironment env)
    {
        String tableName = "test_avro_schema_literal_hive_" + randomNameSuffix();
        String schemaLiteral =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "product_tests_avro_table",
                  "type": "record",
                  "fields": [
                    { "name": "string_col", "type": "string" },
                    { "name": "int_col", "type": "int" }
                  ]
                }
                """;
        env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        try {
            env.executeHiveUpdate(
                    """
                    CREATE TABLE %s
                    ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
                    STORED AS
                    INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
                    OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
                    TBLPROPERTIES ('avro.schema.literal'='%s')
                    """.formatted(tableName, schemaLiteral));
            env.executeHiveUpdate("INSERT INTO %s VALUES ('some text', 123042)".formatted(tableName));

            assertThat(env.executeTrino("SELECT * FROM hive.default." + tableName))
                    .containsExactlyInOrder(row("some text", 123042));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    private String createStructTimestampTable(String tableNamePrefix, StorageFormat format, HiveStorageFormatsEnvironment env)
    {
        return createTestTable(tableNamePrefix, format, ""
                + "("
                + "   id INTEGER,"
                + "   arr ARRAY(TIMESTAMP),"
                + "   map MAP(TIMESTAMP, TIMESTAMP),"
                + "   row ROW(col TIMESTAMP),"
                + "   nested ARRAY(MAP(TIMESTAMP, ROW(col ARRAY(TIMESTAMP))))"
                + ")", env);
    }

    private void assertStructTimestamps(String tableName, Collection<TimestampAndPrecision> data, HiveStorageFormatsEnvironment env)
    {
        SoftAssertions softly = new SoftAssertions();
        for (HiveTimestampPrecision precision : HiveTimestampPrecision.values()) {
            String type = format("timestamp(%d)", precision.getPrecision());
            softly.check(() -> env.executeTrinoInSession(session -> {
                session.executeUpdate(format("SET SESSION hive.timestamp_precision = '%s'", precision.name()));
                assertThat(session.executeQuery(format(
                        "SELECT"
                                + "   typeof(arr),"
                                + "   typeof(map),"
                                + "   typeof(row),"
                                + "   typeof(nested)"
                                + " FROM %s"
                                + " LIMIT 1",
                        tableName)))
                        .as("timestamp container types")
                        .containsOnly(row(
                                format("array(%s)", type),
                                format("map(%1$s, %1$s)", type),
                                format("row(\"col\" %s)", type),
                                format("array(map(%1$s, row(\"col\" array(%1$s))))", type)));
            }));

            softly.check(() -> env.executeTrinoInSession(session -> {
                session.executeUpdate(format("SET SESSION hive.timestamp_precision = '%s'", precision.name()));
                assertThat(session.executeQuery(format(
                        "SELECT"
                                + "   id,"
                                + "   CAST(arr[1] AS VARCHAR),"
                                + "   CAST(map_entries(map)[1][1] AS VARCHAR),"
                                + "   CAST(map_entries(map)[1][2] AS VARCHAR),"
                                + "   CAST(row.col AS VARCHAR),"
                                + "   CAST(map_entries(nested[1])[1][1] AS VARCHAR),"
                                + "   CAST(map_entries(nested[1])[1][2].col[1] AS VARCHAR)"
                                + " FROM %s"
                                + " ORDER BY id",
                        tableName)))
                        .as("timestamp containers as varchar")
                        .containsExactlyInOrder(data.stream()
                                .sorted(comparingInt(TimestampAndPrecision::getId))
                                .map(e -> Row.fromList(Lists.asList(
                                        e.getId(),
                                        nCopies(6, e.getReadValue(precision)).toArray())))
                                .collect(toList()));
            }));

            softly.check(() -> env.executeTrinoInSession(session -> {
                session.executeUpdate(format("SET SESSION hive.timestamp_precision = '%s'", precision.name()));
                assertThat(session.executeQuery(format(
                        "SELECT"
                                + "   id,"
                                + "   arr[1],"
                                + "   map_entries(map)[1][1],"
                                + "   map_entries(map)[1][2],"
                                + "   row.col,"
                                + "   map_entries(nested[1])[1][1],"
                                + "   map_entries(nested[1])[1][2].col[1]"
                                + " FROM %s"
                                + " ORDER BY id",
                        tableName)))
                        .as("timestamp containers")
                        .containsExactlyInOrder(data.stream()
                                .sorted(comparingInt(TimestampAndPrecision::getId))
                                .map(e -> Row.fromList(Lists.asList(
                                        e.getId(),
                                        nCopies(6, Timestamp.valueOf(e.getReadValue(precision))).toArray())))
                                .collect(toList()));
            }));
        }
        softly.assertAll();
    }

    private String createTestTable(String tableNamePrefix, StorageFormat format, String sql, HiveStorageFormatsEnvironment env)
    {
        String formatName = format.getName().toLowerCase(ENGLISH);
        String tableName = format("%s_%s_%s", tableNamePrefix, formatName, randomNameSuffix());
        env.executeTrinoInSession(session -> {
            setAdminRole(session);
            setSessionProperties(session, format);
            session.executeUpdate(
                    format("CREATE TABLE %s %s WITH (%s)", tableName, sql, format.getStoragePropertiesAsSql()));
        });
        return tableName;
    }

    private static void setAdminRole(ProductTestEnvironment.TrinoSession session)
    {
        try {
            session.executeUpdate("SET ROLE admin");
        }
        catch (SQLException _) {
            // The test environments do not properly setup or manage roles
        }
    }

    private void ensureDummyExists(HiveStorageFormatsEnvironment env)
    {
        env.executeHiveUpdate("DROP TABLE IF EXISTS dummy");
        env.executeHiveUpdate("CREATE TABLE dummy (dummy varchar(1))");
        env.executeHiveUpdate("INSERT INTO dummy VALUES ('x')");
    }

    private static void setSessionProperties(ProductTestEnvironment.TrinoSession session, StorageFormat storageFormat)
            throws SQLException
    {
        session.executeUpdate("SET SESSION task_min_writer_count = 4");
        session.executeUpdate("SET SESSION task_scale_writers_enabled = false");
        session.executeUpdate("SET SESSION redistribute_writes = false");
        for (Map.Entry<String, String> sessionProperty : storageFormat.getSessionProperties().entrySet()) {
            setSessionProperty(session, sessionProperty.getKey(), sessionProperty.getValue());
        }
    }

    private static void setSessionProperty(ProductTestEnvironment.TrinoSession session, String key, String value)
            throws SQLException
    {
        if (value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false") || value.chars().allMatch(Character::isDigit)) {
            session.executeUpdate(format("SET SESSION %s = %s", key, value));
            return;
        }
        session.executeUpdate(format("SET SESSION %s = '%s'", key, value));
    }

    private static StorageFormat storageFormat(String name, Map<String, String> sessionProperties)
    {
        return new StorageFormat(name, sessionProperties, ImmutableMap.of());
    }

    private enum WriterEngine
    {
        HIVE,
        TRINO,
    }

    public static class StorageFormat
    {
        private final String name;
        private final Map<String, String> properties;
        private final Map<String, String> sessionProperties;

        private StorageFormat(
                String name,
                Map<String, String> sessionProperties,
                Map<String, String> properties)
        {
            this.name = requireNonNull(name, "name is null");
            this.properties = requireNonNull(properties, "properties is null");
            this.sessionProperties = requireNonNull(sessionProperties, "sessionProperties is null");
        }

        public String getName()
        {
            return name;
        }

        public String getStoragePropertiesAsSql()
        {
            return Stream.concat(
                            Stream.of(Map.entry("format", name)),
                            properties.entrySet().stream())
                    .map(entry -> format("%s = '%s'", entry.getKey(), entry.getValue()))
                    .collect(joining(", "));
        }

        public Map<String, String> getSessionProperties()
        {
            return sessionProperties;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("name", name)
                    .add("properties", properties)
                    .add("sessionProperties", sessionProperties)
                    .toString();
        }
    }

    private static TimestampAndPrecision timestampAndPrecision(
            String writeValue,
            String milliReadValue,
            String microReadValue,
            String nanoReadValue)
    {
        Map<HiveTimestampPrecision, String> readValues = Map.of(
                MILLISECONDS, milliReadValue,
                MICROSECONDS, microReadValue,
                NANOSECONDS, nanoReadValue);
        return new TimestampAndPrecision(writeValue, readValues);
    }

    private static class TimestampAndPrecision
    {
        private static int counter;
        private final int id;
        private final String writeValue;
        private final Map<HiveTimestampPrecision, String> readValues;

        public TimestampAndPrecision(String writeValue, Map<HiveTimestampPrecision, String> readValues)
        {
            this.id = counter++;
            this.writeValue = writeValue;
            this.readValues = readValues;
        }

        public int getId()
        {
            return id;
        }

        public String getWriteValue()
        {
            return writeValue;
        }

        public String getReadValue(HiveTimestampPrecision precision)
        {
            return requireNonNull(readValues.get(precision), "precision not found: " + precision);
        }
    }
}
