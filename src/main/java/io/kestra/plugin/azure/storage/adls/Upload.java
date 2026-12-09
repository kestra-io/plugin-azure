package io.kestra.plugin.azure.storage.adls;

import java.io.InputStream;
import java.net.URI;
import java.security.MessageDigest;

import com.azure.core.util.BinaryData;
import com.azure.core.util.Context;
import com.azure.core.util.FluxUtil;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.options.BlobParallelUploadOptions;
import com.azure.storage.blob.specialized.BlobLeaseClient;
import com.azure.storage.blob.specialized.BlobLeaseClientBuilder;
import com.azure.storage.common.implementation.Constants;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.models.PathHttpHeaders;
import com.azure.storage.file.datalake.options.FileParallelUploadOptions;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.azure.shared.AzureProxyService;
import io.kestra.plugin.azure.storage.adls.abstracts.AbstractDataLakeWithFile;
import io.kestra.plugin.azure.storage.adls.models.AdlsFile;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import reactor.core.scheduler.Schedulers;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Download a json file and upload it to Azure Data Lake Storage.",
            code = """
                id: azure_data_lake_storage_upload
                namespace: company.team

                tasks:
                  - id: download_request
                    type: io.kestra.plugin.core.http.Download
                    uri: adls/product_data/product.json

                  - id: upload_file
                    type: io.kestra.plugin.azure.storage.adls.Upload
                    filePath: "path/to/file/product.json"
                    from: "{{ outputs.download_request.uri }}"
                    connectionString: "{{ secret('AZURE_CONNECTION_STRING') }}"
                    fileSystem: "tasks"
                    endpoint: "https://yourblob.blob.core.windows.net"
                """
        )
    },
    metrics = {
        @Metric(name = "file.size", type = Counter.TYPE, description = "The size of the uploaded file, in bytes.")
    }
)
@Schema(
    title = "Upload a file to Azure Data Lake Storage",
    description = "Uploads a Kestra internal file to ADLS; optionally acquires a short lease via Blob API to avoid concurrent writes. Lease duration defaults to 15s and is clamped to Azure's 15–60s limits."
)
public class Upload extends AbstractDataLakeWithFile implements RunnableTask<Upload.Output> {

    public static final int AZURE_LEASE_MIN_DURATION = 15;
    public static final int AZURE_LEASE_MAX_DURATION = 60;

    @Schema(title = "Source file", description = "kestra:// URI from internal storage to upload")
    @PluginProperty(internalStorageURI = true, group = "main")
    @NotNull
    private Property<String> from;

    @Schema(title = "Use lease", description = "Acquire blob lease before upload to prevent concurrent writers")
    @PluginProperty(group = "advanced")
    private Property<Boolean> useLease;

    @Schema(title = "Lease duration (s)", description = "Lease duration between 15 and 60 seconds; values are clamped")
    @PluginProperty(group = "execution")
    private Property<Integer> leaseDurationSeconds;

    @Schema(
        title = "Validate checksum",
        description = "Compute MD5 client-side and pass it to Azure for server-side integrity verification; on mismatch the upload fails with Md5Mismatch"
    )
    @PluginProperty(group = "reliability")
    private Property<Boolean> validateChecksum;

    @Override
    public Upload.Output run(RunContext runContext) throws Exception {
        URI fromUri = new URI(runContext.render(this.from).as(String.class).orElseThrow());

        try (InputStream is = runContext.storage().getFile(fromUri)) {
            DataLakeFileClient fileClient = this.dataLakeFileClient(runContext);

            boolean enableLease = runContext.render(this.useLease).as(Boolean.class).orElse(false);
            boolean rValidateChecksum = runContext.render(this.validateChecksum).as(Boolean.class).orElse(false);
            int leaseDuration = Math.max(
                AZURE_LEASE_MIN_DURATION,
                Math.min(
                    runContext.render(this.leaseDurationSeconds).as(Integer.class).orElse(AZURE_LEASE_MIN_DURATION),
                    AZURE_LEASE_MAX_DURATION
                )
            );

            String leaseId = null;
            BlobLeaseClient leaseClient = null;
            BlobClient blobClient = null;

            String filePath = fileClient.getFilePath();
            if (enableLease) {
                String endpoint = runContext.render(this.getEndpoint()).as(String.class).orElseThrow();
                String fileSystem = runContext.render(this.getFileSystem()).as(String.class).orElseThrow();
                String connectionString = runContext.render(this.getConnectionString()).as(String.class).orElseThrow();

                var blobServiceClientBuilder = new BlobServiceClientBuilder()
                    .connectionString(connectionString)
                    .endpoint(endpoint);
                AzureProxyService.httpClient(runContext, this.proxy).ifPresent(blobServiceClientBuilder::httpClient);
                BlobServiceClient blobServiceClient = blobServiceClientBuilder.buildClient();

                BlobContainerClient containerClient = blobServiceClient.getBlobContainerClient(fileSystem);
                blobClient = containerClient.getBlobClient(filePath);

                leaseClient = new BlobLeaseClientBuilder()
                    .blobClient(blobClient)
                    .buildClient();

                try {
                    leaseId = leaseClient.acquireLease(leaseDuration);
                    runContext.logger().debug("Acquired lease {} on file {}", leaseId, filePath);
                } catch (Exception e) {
                    runContext.logger().warn("Failed to acquire lease on {}: {}", filePath, e.getMessage());
                }
            }

            try {
                BinaryData binaryData = BinaryData.fromFlux(
                    FluxUtil.toFluxByteBuffer(is, Constants.MAX_INPUT_STREAM_CONVERTER_BUFFER_LENGTH)
                        .subscribeOn(Schedulers.boundedElastic())
                ).block();

                if (enableLease && leaseId != null && binaryData != null) {
                    blobClient.uploadWithResponse(
                        new BlobParallelUploadOptions(binaryData)
                            .setComputeMd5(rValidateChecksum)
                            .setRequestConditions(new BlobRequestConditions().setLeaseId(leaseId)),
                        null,
                        Context.NONE
                    );
                    runContext.logger().debug("Uploaded file {} using blobClient under lease {}", filePath, leaseId);
                } else if (binaryData != null) {
                    FileParallelUploadOptions options = new FileParallelUploadOptions(binaryData);
                    if (rValidateChecksum) {
                        byte[] md5 = MessageDigest.getInstance("MD5").digest(binaryData.toBytes());
                        options.setHeaders(new PathHttpHeaders().setContentMd5(md5));
                    }
                    fileClient.uploadWithResponse(options, null, Context.NONE);
                    runContext.logger().debug("Uploaded file {} using fileClient (no lease)", filePath);
                }

                runContext.metric(Counter.of("file.size", fileClient.getProperties().getFileSize()));

            } finally {
                if (leaseClient != null && leaseId != null) {
                    try {
                        leaseClient.releaseLease();
                        runContext.logger().debug("Released lease {} on {}", leaseId, filePath);
                    } catch (Exception e) {
                        runContext.logger().warn("Failed to release lease {} on {}", leaseId, filePath, e);
                    }
                }
            }

            return Output.builder()
                .file(AdlsFile.of(fileClient))
                .build();
        }
    }

    @SuperBuilder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Uploaded file"
        )
        private final AdlsFile file;
    }
}
