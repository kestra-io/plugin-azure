package io.kestra.plugin.azure.storage.adls;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.rest.PagedFlux;
import com.azure.core.http.rest.PagedResponseBase;
import com.azure.storage.file.datalake.DataLakeFileAsyncClient;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.DataLakeFileSystemAsyncClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceAsyncClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.models.PathItem;
import com.azure.storage.file.datalake.models.PathProperties;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;
import io.kestra.plugin.azure.storage.adls.services.DataLakeService;

import jakarta.inject.Inject;
import reactor.core.publisher.Mono;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

@KestraTest
class TriggerProxyTest {
    @Inject
    RunContextFactory runContextFactory;

    @Test
    void deleteActionForwardsTheProxyToTheDeleteTask() throws Exception {
        var now = OffsetDateTime.now();
        var props = mock(PathProperties.class);
        when(props.getCreationTime()).thenReturn(now);
        when(props.getLastModified()).thenReturn(now);
        when(props.getETag()).thenReturn("etag");
        when(props.getAccessControlList()).thenReturn(List.of());
        var syncFileClient = mock(DataLakeFileClient.class);
        when(syncFileClient.getProperties()).thenReturn(props);
        when(syncFileClient.getFilePath()).thenReturn("dir/file.csv");
        when(syncFileClient.getFileName()).thenReturn("file.csv");
        var syncFsClient = mock(DataLakeFileSystemClient.class);
        when(syncFsClient.getFileClient(anyString())).thenReturn(syncFileClient);
        var syncClient = mock(DataLakeServiceClient.class);
        when(syncClient.getFileSystemClient(anyString())).thenReturn(syncFsClient);

        var item = mock(PathItem.class);
        when(item.getName()).thenReturn("dir/file.csv");
        var asyncFileClient = mock(DataLakeFileAsyncClient.class);
        when(asyncFileClient.readToFile(anyString(), eq(true))).thenReturn(Mono.just(mock(PathProperties.class)));
        var asyncFsClient = mock(DataLakeFileSystemAsyncClient.class);
        when(asyncFsClient.listPaths(any())).thenReturn(
            new PagedFlux<>(() -> Mono.just(new PagedResponseBase<Void, PathItem>(null, 200, new HttpHeaders(), List.of(item), null, null)))
        );
        when(asyncFsClient.getFileAsyncClient(anyString())).thenReturn(asyncFileClient);
        var asyncClient = mock(DataLakeServiceAsyncClient.class);
        when(asyncClient.getFileSystemAsyncClient(anyString())).thenReturn(asyncFsClient);

        try (var proxy = new FakeProxy(USER, PASSWORD); var mocked = mockStatic(DataLakeService.class)) {
            mocked.when(() -> DataLakeService.asyncClient(any(), any(), any(), any(), any(), any(), any())).thenReturn(asyncClient);
            // the first sync client belongs to the trigger, the next one to the Delete task it builds: that one is real
            mocked.when(() -> DataLakeService.client(any(), any(), any(), any(), any(), any(), any())).thenReturn(syncClient).thenCallRealMethod();

            var trigger = Trigger.builder()
                .id("adls-" + IdUtils.create())
                .type(Trigger.class.getName())
                .endpoint(Property.ofValue("http://account.dfs.core.windows.net"))
                .sharedKeyAccountName(Property.ofValue("account"))
                .sharedKeyAccountAccessKey(Property.ofValue("dGVzdC1rZXk="))
                .fileSystem(Property.ofValue("fs"))
                .directoryPath(Property.ofValue("dir"))
                .action(Property.ofValue(Trigger.Action.DELETE))
                .interval(Duration.ofSeconds(10))
                .proxy(proxy.configuration(PASSWORD))
                .build();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            proxy.awaitAuthenticated(() -> trigger.evaluate(context.getKey(), context.getValue().context()));

            assertTrue(proxy.authenticatedRequests.contains("CONNECT account.dfs.core.windows.net:80"), proxy.allRequests.toString());
        }
    }
}
