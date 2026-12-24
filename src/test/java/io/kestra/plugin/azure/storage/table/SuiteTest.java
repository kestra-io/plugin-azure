package io.kestra.plugin.azure.storage.table;

import java.io.*;
import java.math.BigInteger;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.azure.data.tables.models.TableErrorCode;
import com.azure.data.tables.models.TableServiceException;
import com.google.common.collect.ImmutableMap;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.AbstractFlociTest;

import io.micronaut.context.annotation.Value;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class SuiteTest extends AbstractFlociTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @Value("${kestra.variables.globals.azure.tables.endpoint}")
    protected String endpoint;

    @Value("${kestra.variables.globals.azure.blobs.connection-string}")
    protected String connectionString;

    @Value("${kestra.variables.globals.azure.tables.table}")
    protected String table;

    @BeforeEach
    void useFlociStorage() {
        this.endpoint = floci.getTableEndpoint();
        this.connectionString = floci.getStorageConnectionString();
        this.table = TABLE;
    }

    @SuppressWarnings("unchecked")
    @Test
    void run() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        String partitionKey = IdUtils.create();
        String rowKey = IdUtils.create();
        UUID uuid = UUID.randomUUID();

        // data
        File tempFile = File.createTempFile(this.getClass().getSimpleName().toLowerCase() + "_", ".trs");
        OutputStream output = new FileOutputStream(tempFile);
        for (int i = 0; i < 50; i++) {
            HashMap<Object, Object> data = new HashMap<>();
            data.put("partitionKey", partitionKey);
            data.put("rowKey", i == 0 ? rowKey : IdUtils.create());
            data.put(
                "properties", Map.of(
                    "int32", 123456789,
                    "int64", 123456789123456789L,
                    "string", "s",
                    "bool", true,
                    "double", 2147483645.1234d,
                    "guid", uuid,
                    "datetime", ZonedDateTime.parse("2007-05-08T12:35+02:00[Europe/Paris]"),
                    "binary", new BigInteger("DEADBEEF", 16).toByteArray()
                )
            );

            FileSerde.write(output, data);
        }
        URI uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        // create
        Bulk bulk = Bulk.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .from(uri.toString())
            .build();

        Bulk.Output bulkOutput = bulk.run(runContext);
        assertThat(bulkOutput.getCount(), is(50));

        // get
        Get get = Get.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .partitionKey(Property.ofValue(partitionKey))
            .rowKey(Property.ofValue(rowKey))
            .build();

        Get.Output getOutput = get.run(runContext);
        assertThat(getOutput.getRow().getProperties().get("int32"), is(123456789));
        assertThat(getOutput.getRow().getProperties().get("int64"), is(123456789123456789L));
        assertThat(getOutput.getRow().getProperties().get("string"), is("s"));
        assertThat(getOutput.getRow().getProperties().get("bool"), is(true));
        assertThat(getOutput.getRow().getProperties().get("double"), is(2147483645.1234d));
        assertThat(
            getOutput.getRow().getProperties().get("guid"), is(ByteBuffer.allocate(2 * Long.BYTES).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array())
        );
        // Azure normalizes the stored value to UTC, Floci keeps the written offset, so compare instants.
        assertThat(
            ((OffsetDateTime) getOutput.getRow().getProperties().get("datetime")).toInstant(),
            is(OffsetDateTime.parse("2007-05-08T10:35Z").toInstant())
        );
        assertThat(getOutput.getRow().getProperties().get("binary"), is(new BigInteger("DEADBEEF", 16).toByteArray()));

        // list
        List list = List.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .maxFiles(Property.ofValue(50))
            .filter(Property.ofValue("PartitionKey eq '" + partitionKey + "'"))
            .build();

        List.Output listOutput = list.run(runContext);

        InputStream inputStream = new BufferedInputStream(storageInterface.get(TenantService.MAIN_TENANT, null, listOutput.getUri()));
        java.util.List<Map<String, Object>> result = new ArrayList<>();
        FileSerde.read(inputStream, r -> result.add((Map<String, Object>) r));

        assertThat(listOutput.getCount(), is(50L));
        assertThat(result.size(), is(50));
        assertThat(((Map<String, Object>) result.getFirst().get("properties")).get("int32"), is(123456789));

        List listWithDefaultLimit = List.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .filter(Property.ofValue("PartitionKey eq '" + partitionKey + "'"))
            .build();

        List.Output listOutputWithDefaultLimit = listWithDefaultLimit.run(runContext);

        assertThat(listOutputWithDefaultLimit.getCount(), is(25L));

        // delete
        Delete delete = Delete.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .partitionKey(Property.ofValue(partitionKey))
            .rowKey(Property.ofValue(rowKey))
            .build();

        delete.run(runContext);

        // is deleted
        TableServiceException e = assertThrows(TableServiceException.class, () ->
        {
            get.run(runContext);
        });

        assertThat(e.getValue().getErrorCode(), is(TableErrorCode.RESOURCE_NOT_FOUND));
    }

    @Test
    void shouldKeepExpressionsFromFileAsText() throws Exception {
        var partitionKey = IdUtils.create();
        var output = new ByteArrayOutputStream();
        FileSerde.write(output, row(partitionKey, "{{ 7 * 7 }}"));
        var uri = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new ByteArrayInputStream(output.toByteArray()));

        assertStoredValue(uri.toString(), Map.of(), partitionKey);
    }

    @Test
    void shouldRenderInlineMapOnce() throws Exception {
        var partitionKey = IdUtils.create();

        assertStoredValue(row(partitionKey, "{{ value }}"), Map.of("value", "{{ 7 * 7 }}"), partitionKey);
    }

    @Test
    void shouldRenderInlineListOnce() throws Exception {
        var partitionKey = IdUtils.create();

        assertStoredValue(java.util.List.of(row(partitionKey, "{{ value }}")), Map.of("value", "{{ 7 * 7 }}"), partitionKey);
    }

    // Data returns lists of Map.of() unrendered, real flows produce LinkedHashMap
    private Map<String, Object> row(String partitionKey, String value) {
        var row = new LinkedHashMap<String, Object>();
        row.put("partitionKey", partitionKey);
        row.put("rowKey", "row");
        row.put("properties", new LinkedHashMap<>(Map.of("value", value)));
        return row;
    }

    private void assertStoredValue(Object from, Map<String, Object> variables, String partitionKey) throws Exception {
        var runContext = runContextFactory.of(variables);

        Bulk.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .from(from)
            .build()
            .run(runContext);

        var output = Get.builder()
            .endpoint(Property.ofValue(this.endpoint))
            .connectionString(Property.ofValue(connectionString))
            .table(Property.ofValue(this.table))
            .partitionKey(Property.ofValue(partitionKey))
            .rowKey(Property.ofValue("row"))
            .build()
            .run(runContext);

        assertThat(output.getRow().getProperties().get("value"), is("{{ 7 * 7 }}"));
    }
}
