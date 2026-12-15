package io.kestra.plugin.azure.storage.adls.services;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import com.azure.core.credential.AzureNamedKeyCredential;
import com.azure.core.http.rest.PagedIterable;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import com.azure.storage.file.datalake.models.PathItem;
import com.azure.storage.file.datalake.models.PathProperties;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.FileUtils;
import io.kestra.plugin.azure.shared.AzureProxyService;
import io.kestra.plugin.azure.storage.adls.models.AdlsFile;
import io.kestra.plugin.azure.storage.services.ChecksumValidator;

public class DataLakeService {
    public static URI read(RunContext runContext, DataLakeFileClient client) throws IOException {
        return read(runContext, client, null);
    }

    public static URI read(
        RunContext runContext,
        DataLakeFileClient client,
        ChecksumValidator.Options checksumOptions) throws IOException {
        File tempFile = runContext.workingDir().createTempFile(FileUtils.getExtension(client.getFileName())).toFile();
        PathProperties pathProperties = client.readToFile(tempFile.getAbsolutePath(), true);

        runContext.metric(Counter.of("file.size", pathProperties.getFileSize()));

        ChecksumValidator.verify(
            runContext,
            tempFile,
            pathProperties.getContentMd5(),
            checksumOptions,
            client.getFilePath()
        );

        return runContext.storage().putFile(tempFile);
    }

    public static List<AdlsFile> list(DataLakeFileSystemClient fileSystemClient, String directoryPath) {
        ListPathsOptions options = new ListPathsOptions();
        options.setPath(directoryPath);

        PagedIterable<PathItem> pagedIterable = fileSystemClient.listPaths(options, Duration.ofSeconds(30L));

        java.util.Iterator<PathItem> iterator = pagedIterable.iterator();

        List<AdlsFile> fileList = new ArrayList<>();

        while (iterator.hasNext()) {
            PathItem item = iterator.next();
            fileList.add(AdlsFile.of(fileSystemClient.getFileClient(item.getName())));
        }
        return fileList;
    }

    public static DataLakeServiceClient client(
        String endpoint,
        String connectionString,
        String sharedKeyAccountName,
        String sharedKeyAccountAccessKey,
        String sasToken,
        ProxyConfiguration proxy,
        RunContext runContext) throws IllegalVariableEvaluationException {
        return clientBuilder(endpoint, connectionString, sharedKeyAccountName, sharedKeyAccountAccessKey, sasToken, proxy, runContext).buildClient();
    }

    public static com.azure.storage.file.datalake.DataLakeServiceAsyncClient asyncClient(
        String endpoint,
        String connectionString,
        String sharedKeyAccountName,
        String sharedKeyAccountAccessKey,
        String sasToken,
        ProxyConfiguration proxy,
        RunContext runContext) throws IllegalVariableEvaluationException {
        return clientBuilder(endpoint, connectionString, sharedKeyAccountName, sharedKeyAccountAccessKey, sasToken, proxy, runContext).buildAsyncClient();
    }

    private static DataLakeServiceClientBuilder clientBuilder(
        String endpoint,
        String connectionString,
        String sharedKeyAccountName,
        String sharedKeyAccountAccessKey,
        String sasToken,
        ProxyConfiguration proxy,
        RunContext runContext) throws IllegalVariableEvaluationException {
        DataLakeServiceClientBuilder builder = new DataLakeServiceClientBuilder();
        var httpClient = AzureProxyService.httpClient(runContext, proxy);
        httpClient.ifPresent(builder::httpClient);

        if (endpoint != null) {
            builder.endpoint(endpoint);
        }

        if (connectionString != null) {
            builder.connectionString(connectionString);
        } else if (sharedKeyAccountName != null && sharedKeyAccountAccessKey != null) {
            builder.credential(
                new AzureNamedKeyCredential(
                    sharedKeyAccountName,
                    sharedKeyAccountAccessKey
                )
            );
        } else if (sasToken != null) {
            builder.sasToken(sasToken);
        } else {
            var credentialBuilder = new DefaultAzureCredentialBuilder();
            httpClient.ifPresent(credentialBuilder::httpClient);
            builder.credential(credentialBuilder.build());
        }

        return builder;
    }
}
