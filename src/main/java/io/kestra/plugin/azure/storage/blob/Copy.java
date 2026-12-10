package io.kestra.plugin.azure.storage.blob;

import java.time.OffsetDateTime;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.sas.BlobSasPermission;
import com.azure.storage.blob.sas.BlobServiceSasSignatureValues;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.shared.storage.blob.abstracts.AbstractBlobStorageWithSas;
import io.kestra.plugin.azure.shared.storage.blob.models.Blob;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: azure_storage_blob_copy
                namespace: company.team

                tasks:
                  - id: copy
                    type: io.kestra.plugin.azure.storage.blob.Copy
                    from:
                      container: "my-container"
                      name: "path/to/file"
                    to:
                      container: "my-container2"
                      name: "path/to/file2"
                """
        )
    }
)
@Schema(
    title = "Copy a blob within Azure Storage",
    description = "Copies a blob to another container/path using a short-lived SAS token; optionally deletes the source after copy."
)
public class Copy extends AbstractBlobStorageWithSas implements RunnableTask<Copy.Output> {
    @Schema(title = "Source blob", description = "Container and blob path to copy from")
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    private CopyObject from;

    @Schema(title = "Destination blob", description = "Container and blob path to copy to")
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    private CopyObject to;

    @Schema(title = "Delete source after copy", description = "If true, removes the source blob when copy finishes; default false")
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> delete = Property.ofValue(false);

    @Override
    public Output run(RunContext runContext) throws Exception {
        BlobServiceClient client = this.client(runContext);

        BlobContainerClient fromContainerClient = client.getBlobContainerClient(runContext.render(this.from.container).as(String.class).orElse(null));
        BlobClient fromBlobClient = fromContainerClient.getBlobClient(runContext.render(this.from.name).as(String.class).orElseThrow());

        BlobContainerClient toContainerClient = client.getBlobContainerClient(runContext.render(this.to.container).as(String.class).orElse(null));
        BlobClient toBlobClient = toContainerClient.getBlobClient(runContext.render(this.to.name).as(String.class).orElseThrow());

        OffsetDateTime expiryTime = OffsetDateTime.now().plusMinutes(15);
        BlobSasPermission permission = new BlobSasPermission().setReadPermission(true);

        BlobServiceSasSignatureValues values = new BlobServiceSasSignatureValues(expiryTime, permission)
            .setStartTime(OffsetDateTime.now());

        toBlobClient.copyFromUrl(fromBlobClient.getBlobUrl() + "?" + fromBlobClient.generateSas(values));

        if (runContext.render(this.delete).as(Boolean.class).orElseThrow()) {
            Delete.builder()
                .id(this.id)
                .type(Delete.class.getName())
                .endpoint(this.endpoint)
                .connectionString(this.connectionString)
                .sharedKeyAccountName(this.sharedKeyAccountName)
                .sharedKeyAccountAccessKey(this.sharedKeyAccountAccessKey)
                .sasToken(this.sasToken)
                .proxy(this.proxy)
                .container(this.from.container)
                .name(this.from.name)
                .build()
                .run(runContext);
        }

        return Output
            .builder()
            .blob(Blob.of(toBlobClient))

            .build();
    }

    @SuperBuilder(toBuilder = true)
    @Getter
    @NoArgsConstructor
    public static class CopyObject {
        @Schema(
            title = "Source/destination container"
        )
        @NotNull
        Property<String> container;

        @Schema(
            title = "Blob path",
            description = "Full blob name (virtual path) inside the container"
        )
        @NotNull
        Property<String> name;
    }

    @SuperBuilder
    @Getter
    @NoArgsConstructor
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Copied blob"
        )
        private Blob blob;
    }
}
