package io.kestra.plugin.azure.storage.blob;

import java.net.URI;
import java.util.AbstractMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.commons.lang3.tuple.Pair;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.models.BlobProperties;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.shared.storage.blob.abstracts.AbstractBlobStorageContainerInterface;
import io.kestra.plugin.azure.shared.storage.blob.abstracts.AbstractBlobStorageWithSas;
import io.kestra.plugin.azure.shared.storage.blob.abstracts.ListInterface;
import io.kestra.plugin.azure.shared.storage.blob.models.Blob;
import io.kestra.plugin.azure.storage.blob.abstracts.ActionInterface;
import io.kestra.plugin.azure.storage.blob.services.BlobService;
import io.kestra.plugin.azure.storage.services.ChecksumValidatedInterface;
import io.kestra.plugin.azure.storage.services.ChecksumValidator;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.utils.Rethrow.throwFunction;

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
                id: azure_storage_blob_downloads
                namespace: company.team

                tasks:
                  - id: downloads
                    type: io.kestra.plugin.azure.storage.blob.Downloads
                    endpoint: "https://yourblob.blob.core.windows.net"
                    connectionString: "DefaultEndpointsProtocol=...=="
                    container: "mydata"
                    prefix: "sub-dir"
                    delimiter: "/"
                    action: NONE
                """
        )
    }
)
@Schema(
    title = "Download multiple blobs to Kestra storage",
    description = "Lists blobs with optional prefix/regex, downloads them to internal storage, and optionally archives or moves according to action."
)
public class Downloads extends AbstractBlobStorageWithSas
    implements RunnableTask<Downloads.Output>, ListInterface, ActionInterface, AbstractBlobStorageContainerInterface, ChecksumValidatedInterface {
    @Schema(title = "Container", description = "Target container to list and download from")
    @PluginProperty(group = "main")
    private Property<String> container;

    @Schema(title = "Prefix", description = "Limits listing to blobs starting with this path")
    @PluginProperty(group = "source")
    private Property<String> prefix;

    @Schema(title = "Regex filter", description = "Java regex applied to blob names after prefix")
    @PluginProperty(group = "processing")
    protected Property<String> regexp;

    @Schema(title = "Delimiter", description = "Virtual folder delimiter for listing")
    @PluginProperty(group = "processing")
    protected Property<String> delimiter;

    @Builder.Default
    @Schema(title = "Post-action", description = "Action to apply after download (NONE, DELETE, MOVE)")
    @PluginProperty(group = "processing")
    private Property<ActionInterface.Action> action = Property.ofValue(ActionInterface.Action.NONE);

    @Schema(title = "Move destination", description = "Target path when action=MOVE")
    private Copy.CopyObject moveTo;

    @Builder.Default
    @Schema(title = "List filter", description = "FILES or DIRECTORIES filter for listing; defaults to FILES")
    @PluginProperty(group = "processing")
    private Property<Filter> filter = Property.ofValue(Filter.FILES);

    @Schema(
        title = "The maximum number of files to download",
        description = "Limits the number of blobs downloaded. If not specified, all matching blobs will be downloaded."
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Integer> maxFiles = Property.ofValue(25);

    private Property<Boolean> validateChecksum;

    private Property<Boolean> failOnMissingChecksum;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFilter = runContext.render(this.filter).as(Filter.class).orElse(Filter.FILES);
        var rDelimiter = runContext.render(this.delimiter).as(String.class).orElse(null);
        if (rDelimiter != null && (rFilter == Filter.DIRECTORY || rFilter == Filter.BOTH)) {
            throw new IllegalArgumentException("Downloads does not support '" + rFilter + "' filter with a delimiter because virtual directory prefixes cannot be downloaded. Remove 'delimiter' or set 'filter' to FILES.");
        }

        List task = List.builder()
            .id(this.id)
            .type(List.class.getName())
            .endpoint(this.endpoint)
            .connectionString(this.connectionString)
            .sharedKeyAccountName(this.sharedKeyAccountName)
            .sharedKeyAccountAccessKey(this.sharedKeyAccountAccessKey)
            .sasToken(this.sasToken)
            .proxy(this.proxy)
            .container(this.container)
            .prefix(this.prefix)
            .delimiter(this.delimiter)
            .regexp(this.regexp)
            .filter(this.filter)
            .maxFiles(this.maxFiles)
            .build();
        List.Output run = task.run(runContext);

        var rAction = runContext.render(this.action)
            .as(ActionInterface.Action.class)
            .orElse(ActionInterface.Action.NONE);

        var moveTargets = BlobService.moveTargets(run.getBlobs(), rAction, this.moveTo, runContext, this.prefix);

        BlobServiceClient client = this.client(runContext);
        BlobContainerClient containerClient = client.getBlobContainerClient(runContext.render(this.container).as(String.class).orElse(null));

        ChecksumValidator.Options checksumOptions = ChecksumValidator.resolve(
            runContext, validateChecksum, failOnMissingChecksum, null, null
        );

        java.util.List<Blob> list = run
            .getBlobs()
            .stream()
            .map(throwFunction(object ->
            {
                BlobClient blobClient = containerClient.getBlobClient(object.getName());

                Pair<BlobProperties, URI> download = BlobService.download(runContext, blobClient, checksumOptions);

                return Blob.of(blobClient, download.getLeft())
                    .withUri(download.getRight());
            }))
            .collect(Collectors.toList());

        Map<String, URI> outputFiles = list.stream()
            .filter(blob -> !blob.getName().endsWith("/"))
            .map(blob -> new AbstractMap.SimpleEntry<>(blob.getName(), blob.getUri()))
            .collect(Collectors.toMap(AbstractMap.SimpleEntry::getKey, AbstractMap.SimpleEntry::getValue));

        BlobService.archive(
            run.getBlobs(),
            rAction,
            this.moveTo,
            moveTargets,
            runContext,
            this,
            this,
            this.proxy
        );

        return Output
            .builder()
            .blobs(list)
            .outputFiles(outputFiles)
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Downloaded blobs"
        )
        private final java.util.List<Blob> blobs;

        @Schema(
            title = "Downloaded files map",
            description = "Map of blob name to kestra:// URI of the downloaded file"
        )
        private final Map<String, URI> outputFiles;
    }
}