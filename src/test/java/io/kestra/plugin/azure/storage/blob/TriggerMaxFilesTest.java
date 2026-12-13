package io.kestra.plugin.azure.storage.blob;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.rest.PagedFlux;
import com.azure.core.http.rest.PagedResponseBase;
import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobItemProperties;
import com.azure.storage.blob.models.BlobProperties;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.scheduler.model.TriggerState;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.storage.blob.abstracts.ActionInterface;
import io.kestra.plugin.azure.storage.blob.services.BlobService;

import jakarta.inject.Inject;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@KestraTest
class TriggerMaxFilesTest {
    @Inject
    private RunContextFactory runContextFactory;

    private final List<BlobItem> listed = new ArrayList<>();

    @Test
    void shouldFireOneBlobPerPollWhenMaxFilesIsOneAndActionIsNone() throws Exception {
        listed.addAll(List.of(blobItem("a.csv", "1"), blobItem("b.csv", "1"), blobItem("c.csv", "1")));

        try (var ignored = mockBlobService()) {
            var trigger = trigger();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            assertThat(fired(trigger, context)).containsExactly("a.csv:CREATE");
            assertThat(fired(trigger, context)).containsExactly("b.csv:CREATE");
            assertThat(fired(trigger, context)).containsExactly("c.csv:CREATE");
            assertThat(fired(trigger, context)).isEmpty();

            listed.add(blobItem("d.csv", "1"));
            assertThat(fired(trigger, context)).containsExactly("d.csv:CREATE");
        }
    }

    @Test
    void shouldFireUpdatesBeyondMaxFilesOnLaterPolls() throws Exception {
        listed.addAll(List.of(blobItem("a.csv", "1"), blobItem("b.csv", "1")));

        try (var ignored = mockBlobService()) {
            var trigger = trigger();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);
            fired(trigger, context);
            fired(trigger, context);

            listed.clear();
            listed.addAll(List.of(blobItem("a.csv", "2"), blobItem("b.csv", "2")));

            assertThat(fired(trigger, context)).containsExactly("a.csv:UPDATE");
            assertThat(fired(trigger, context)).containsExactly("b.csv:UPDATE");
            assertThat(fired(trigger, context)).isEmpty();
        }
    }

    private MockedStatic<BlobService> mockBlobService() {
        var asyncClient = mock(BlobServiceAsyncClient.class);
        var containerClient = mock(BlobContainerAsyncClient.class);
        var blobClient = mock(BlobAsyncClient.class);
        var props = mock(BlobProperties.class);
        when(props.getBlobSize()).thenReturn(1L);
        when(asyncClient.getBlobContainerAsyncClient(anyString())).thenReturn(containerClient);
        when(containerClient.listBlobs(any())).thenAnswer(invocation -> pagedFlux(List.copyOf(listed)));
        when(containerClient.getBlobAsyncClient(anyString())).thenReturn(blobClient);
        when(blobClient.downloadToFile(anyString(), eq(true))).thenReturn(Mono.just(props));

        var mocked = mockStatic(BlobService.class);
        mocked.when(() -> BlobService.asyncClient(any(), any(), any(), any(), any(), any())).thenReturn(asyncClient);
        return mocked;
    }

    private static Trigger trigger() {
        return Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .connectionString(Property.ofValue("DefaultEndpointsProtocol=https;AccountName=dummy;AccountKey=dummy;EndpointSuffix=core.windows.net"))
            .container(Property.ofValue("container"))
            .action(Property.ofValue(ActionInterface.Action.NONE))
            .maxFiles(Property.ofValue(1))
            .interval(Duration.ofSeconds(10))
            .build();
    }

    @SuppressWarnings("unchecked")
    private static List<String> fired(Trigger trigger, Map.Entry<ConditionContext, TriggerState> context) throws Exception {
        var execution = trigger.evaluate(context.getKey(), context.getValue().context());
        if (execution.isEmpty()) {
            return List.of();
        }
        var blobs = (List<Map<String, Object>>) execution.get().getTrigger().getVariables().get("blobs");
        return blobs.stream().map(blob -> blob.get("name") + ":" + blob.get("changeType")).toList();
    }

    private static BlobItem blobItem(String name, String version) {
        return new BlobItem()
            .setName(name)
            .setProperties(new BlobItemProperties()
                .setContentType("text/csv")
                .setETag(name + "-" + version)
                .setLastModified(OffsetDateTime.parse("2026-12-01T00:00:00Z")));
    }

    private static PagedFlux<BlobItem> pagedFlux(List<BlobItem> items) {
        return new PagedFlux<>(() -> Mono.just(new PagedResponseBase<Void, BlobItem>(null, 200, new HttpHeaders(), items, null, null)));
    }
}
