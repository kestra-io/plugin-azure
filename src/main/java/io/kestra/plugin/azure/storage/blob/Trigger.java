package io.kestra.plugin.azure.storage.blob;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.LoggerFactory;

import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobProperties;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.fasterxml.jackson.annotation.JsonUnwrapped;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.utils.FileUtils;
import io.kestra.plugin.azure.client.AzureProxies;
import io.kestra.plugin.azure.shared.AbstractConnectionInterface;
import io.kestra.plugin.azure.shared.AzureClientWithSasInterface;
import io.kestra.plugin.azure.shared.storage.blob.abstracts.AbstractBlobStorageContainerInterface;
import io.kestra.plugin.azure.shared.storage.blob.abstracts.ListInterface;
import io.kestra.plugin.azure.shared.storage.blob.models.Blob;
import io.kestra.plugin.azure.storage.blob.abstracts.ActionInterface;
import io.kestra.plugin.azure.storage.blob.services.BlobService;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Min;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import static io.kestra.core.models.triggers.StatefulTriggerService.*;

@SuperBuilder
@NoArgsConstructor
@Getter
@ToString
@EqualsAndHashCode

@Schema(
    title = "Trigger a flow on a new file arrival in an Azure Blob Storage container",
    description = "This trigger will poll the specified Azure Blob Storage container every `interval`. "
        + "Using the `prefix` and `regexp` properties, you can define which files' arrival will trigger the flow. "
        + "Under the hood, we use the Azure Blob Storage API to list the files in a specified location and "
        + "download them to the internal storage and process them with the declared `action`. "
        + "You can use the `action` property to move or delete the files from the container after processing "
        + "to avoid the trigger being fired again for the same files during the next polling interval."
)

@Plugin(
    metrics = {
        @Metric(name = "file.size", type = Counter.TYPE, description = "The size of the downloaded blob, in bytes.")
    },
    examples = {
        @Example(
            title = "Run a flow if one or more files arrived in the specified Azure Blob Storage container location. "
                + "Then, process all files in a for-loop either sequentially or concurrently, depending on the "
                + "`concurrencyLimit` property.",
            full = true,
            code = """
                id: react_to_files
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.Loop
                    concurrencyLimit: 1
                    values: "{{ trigger.blobs | jq('.[].uri') }}"
                    tasks:
                      - id: log_file
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ item.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.azure.storage.blob.Trigger
                    interval: PT5M
                    endpoint: "https://yourblob.blob.core.windows.net"
                    connectionString: "{{ secret('AZURE_CONNECTION_STRING') }}"
                    container: myBlobContainer
                    prefix: yourDirectory/subdirectory
                    action: MOVE
                    moveTo:
                      container: mydata
                      name: archive
                """
        ),
        @Example(
            title = "Run a flow whenever one or more files arrived in the specified Azure Blob Storage container "
                + "location. Then, process files and delete processed files to avoid re-triggering the flow for "
                + "the same Blob objects during the next polling interval.",
            full = true,
            code = """
                id: process_and_delete_files
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.Loop
                    values: "{{ trigger.blobs | jq('.[].name') }}"
                    tasks:
                      - id: log_file
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ item.value }}"

                      - id: delete
                        type: io.kestra.plugin.azure.storage.blob.Delete
                        endpoint: "https://yourblob.blob.core.windows.net"
                        connectionString: "{{ secret('AZURE_CONNECTION_STRING') }}"
                        container: myBlobContainer
                        name: "{{ item.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.azure.storage.blob.Trigger
                    endpoint: "https://yourblob.blob.core.windows.net"
                    connectionString: "{{ secret('AZURE_CONNECTION_STRING') }}"
                    container: myBlobContainer
                    prefix: yourDirectory/subdirectory
                    action: NONE
                    moveTo:
                      container: myBlobContainer
                      name: archive
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Trigger.Output>, AbstractConnectionInterface, ListInterface, ActionInterface,

    AbstractBlobStorageContainerInterface, AzureClientWithSasInterface, StatefulTriggerInterface {

    @Builder.Default
    private final Duration interval = Duration.ofSeconds(60);

    protected Property<String> endpoint;

    @PluginProperty(group = "connection", secret = true)
    protected Property<String> connectionString;

    protected Property<String> sharedKeyAccountName;

    @PluginProperty(group = "connection", secret = true)
    protected Property<String> sharedKeyAccountAccessKey;

    @PluginProperty(group = "connection", secret = true)
    protected Property<String> sasToken;

    @Schema(
        title = AzureProxies.PROXY_TITLE,
        description = AzureProxies.PROXY_DESCRIPTION,
        example = AzureProxies.PROXY_EXAMPLE
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;

    private Property<String> container;

    private Property<String> prefix;

    protected Property<String> regexp;

    protected Property<String> delimiter;

    private Property<ActionInterface.Action> action;

    private Copy.CopyObject moveTo;

    @Builder.Default
    private Property<ListInterface.Filter> filter = Property.ofValue(Filter.FILES);

    @Schema(
        title = "Max files",
        description = """
            The maximum number of new or updated blobs to process per evaluation. Blobs already seen do not count toward this limit, and the remaining new or updated blobs are processed on later evaluations. Defaults to 25, minimum 1.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<@Min(1) Integer> maxFiles = Property.ofValue(25);

    @Builder.Default
    private final Property<On> on = Property.ofValue(On.CREATE_OR_UPDATE);

    private Property<String> stateKey;

    private Property<Duration> stateTtl;

    @Builder.Default
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @Getter(AccessLevel.NONE)
    private transient AtomicReference<Disposable> disposable = new AtomicReference<>();

    @Builder.Default
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @Getter(AccessLevel.NONE)
    private transient AtomicBoolean killed = new AtomicBoolean(false);

    @Builder.Default
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @Getter(AccessLevel.NONE)
    private transient AtomicReference<CountDownLatch> latchRef = new AtomicReference<>();

    // Bounds the listing only; downloads are intentionally unbounded. Overridable for tests.
    @Builder.Default
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @Getter(AccessLevel.NONE)
    transient Duration listTimeout = Duration.ofSeconds(30);

    @Override
    public void kill() {
        if (killed.compareAndSet(false, true)) {
            cancelInFlight();
        }
    }

    private void cancelInFlight() {
        Disposable current = disposable.getAndSet(null);
        if (current != null) {
            try {
                current.dispose();
            } catch (Exception e) {
                LoggerFactory.getLogger(this.getClass()).warn("Failed to dispose subscription", e);
            }
        }
        CountDownLatch latch = latchRef.get();
        if (latch != null) {
            latch.countDown();
        }
    }

    private void await(CountDownLatch latch, Disposable currentDisposable, Duration timeout) throws InterruptedException, TimeoutException {
        this.latchRef.set(latch);
        this.disposable.set(currentDisposable);
        if (killed.get()) {
            this.cancelInFlight();
        }
        try {
            if (timeout == null) {
                latch.await();
            } else if (!latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new TimeoutException("Listing did not complete within " + timeout.toSeconds() + "s");
            }
        } finally {
            this.cancelInFlight();
        }
    }

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        var runContext = conditionContext.getRunContext();
        var rOn = runContext.render(on).as(On.class).orElse(On.CREATE_OR_UPDATE);
        var rStateKey = runContext.render(stateKey).as(String.class).orElse(StatefulTriggerService.defaultKey(context.getNamespace(), context.getFlowId(), id));
        var rStateTtl = runContext.render(stateTtl).as(Duration.class);

        var asyncClient = BlobService.asyncClient(
            this.endpoint, this.connectionString, this.sharedKeyAccountName, this.sharedKeyAccountAccessKey, this.sasToken, this.proxy, runContext
        );
        var rContainer = runContext.render(this.container).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`container` is required: set the name of the Blob container to watch."));
        var containerAsyncClient = asyncClient.getBlobContainerAsyncClient(rContainer);

        var options = new ListBlobsOptions().setPrefix(runContext.render(this.prefix).as(String.class).orElse(null));

        var rDelimiter = runContext.render(this.delimiter).as(String.class).orElse(null);
        Flux<BlobItem> flux = rDelimiter != null ? containerAsyncClient.listBlobsByHierarchy(rDelimiter, options) : containerAsyncClient.listBlobs(options);

        var renderedRegexp = runContext.render(this.regexp).as(String.class).orElse(null);
        var renderedFilter = runContext.render(this.filter).as(Filter.class).orElse(Filter.FILES);
        var rMaxFiles = runContext.render(this.maxFiles).as(Integer.class).orElse(25);

        var previousState = readState(runContext, rStateKey, rStateTtl);
        var listLatch = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();
        var list = new ArrayList<Blob>();
        var toFireCount = new AtomicInteger();

        var listDisposable = flux
            .filter(item ->
            {
                boolean isDir = Boolean.TRUE.equals(item.isPrefix()) || (item.getProperties() != null && item.getProperties().getContentType() == null);
                if (renderedFilter == Filter.FILES && isDir)
                    return false;
                if (renderedFilter == Filter.DIRECTORY && !isDir)
                    return false;
                if (renderedRegexp != null && !item.getName().matches(renderedRegexp))
                    return false;
                return true;
            })
            .map(item -> Blob.of(containerAsyncClient.getBlobContainerName(), item))
            // Already seen blobs do not count toward maxFiles, otherwise they hide newer blobs when action is NONE.
            .takeUntil(blob ->
            {
                var candidate = candidate(rContainer, blob);
                return shouldFire(previousState.get(candidate.uri()), candidate.version(), rOn) && toFireCount.incrementAndGet() >= rMaxFiles;
            })
            .subscribe(
                list::add,
                err ->
                {
                    error.set(err);
                    listLatch.countDown();
                },
                listLatch::countDown
            );

        this.await(listLatch, listDisposable, listTimeout);

        if (killed.get())
            return Optional.empty();
        if (error.get() != null) {
            if (error.get() instanceof Exception e)
                throw e;
            throw new Exception(error.get());
        }

        if (list.isEmpty()) {
            return Optional.empty();
        }

        if (toFireCount.get() >= rMaxFiles) {
            runContext.logger().warn("Reached the maxFiles limit of {}. More blobs may remain and will be picked up on the next poll.", rMaxFiles);
        }

        var rAction = runContext.render(this.action).as(ActionInterface.Action.class).orElse(null);
        var firing = new ArrayList<Map.Entry<Blob, ChangeType>>();

        for (var blob : list) {
            var stateChange = computeAndUpdateState(previousState, candidate(rContainer, blob), rOn);

            if (stateChange.fire()) {
                firing.add(Map.entry(blob, stateChange.isNew() ? ChangeType.CREATE : ChangeType.UPDATE));
            }
        }

        // Fail before any download or state write so a collision does not mark the blobs as seen.
        var moveTargets = BlobService.moveTargets(firing.stream().map(Map.Entry::getKey).toList(), rAction, this.moveTo, runContext, this.prefix);

        var actionBlobs = new ArrayList<Blob>();
        var toFire = new ArrayList<TriggeredBlob>();

        for (var entry : firing) {
            if (killed.get())
                return Optional.empty();

            var blob = entry.getKey();
            var changeType = entry.getValue();
            var tempFile = runContext.workingDir().createTempFile(FileUtils.getExtension(blob.getName())).toFile();
            var dlLatch = new CountDownLatch(1);
            error.set(null);
            var propsRef = new AtomicReference<BlobProperties>();

            var blobAsyncClient = containerAsyncClient.getBlobAsyncClient(blob.getName());
            var dlDisposable = blobAsyncClient.downloadToFile(tempFile.getAbsolutePath(), true)
                .subscribe(
                    props ->
                    {
                        propsRef.set(props);
                        dlLatch.countDown();
                    },
                    err ->
                    {
                        error.set(err);
                        dlLatch.countDown();
                    },
                    dlLatch::countDown
                );
            this.await(dlLatch, dlDisposable, null);

            if (killed.get())
                return Optional.empty();
            if (error.get() != null) {
                if (error.get() instanceof Exception e)
                    throw e;
                throw new Exception(error.get());
            }

            var blobProperties = propsRef.get();
            runContext.metric(Counter.of("file.size", blobProperties.getBlobSize()));

            var readFileUri = runContext.storage().putFile(tempFile);
            var downloadedBlob = blob.withUri(readFileUri);
            actionBlobs.add(blob);

            toFire.add(
                TriggeredBlob.builder()
                    .blob(downloadedBlob)
                    .changeType(changeType)
                    .build()
            );
        }

        if (toFire.isEmpty()) {
            // Persist the baseline even when nothing fires, otherwise a later update is seen as a new blob.
            if (!killed.get()) {
                writeState(runContext, rStateKey, previousState, rStateTtl);
            }
            return Optional.empty();
        }

        // Last kill check: everything below (state write, archive, execution) must commit as one unit.
        if (killed.get()) {
            return Optional.empty();
        }

        writeState(runContext, rStateKey, previousState, rStateTtl);
        BlobService.archive(actionBlobs, rAction, this.moveTo, moveTargets, runContext, this, this, this.proxy);
        var output = Output.builder().blobs(toFire).build();
        return Optional.of(TriggerService.generateExecution(this, conditionContext, context, output));
    }

    private static StatefulTriggerService.Entry candidate(String container, Blob blob) {
        var modifiedAt = Optional.ofNullable(blob.getLastModified()).map(OffsetDateTime::toInstant).orElse(Instant.now());
        var version = Optional.ofNullable(blob.getETag()).orElse(String.valueOf(modifiedAt.toEpochMilli()));
        return StatefulTriggerService.Entry.candidate("az://%s/%s".formatted(container, blob.getName()), version, modifiedAt);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "List of blobs that triggered the flow, each with its change type")
        private final java.util.List<TriggeredBlob> blobs;
    }

    @Getter
    @AllArgsConstructor
    @Builder
    public static class TriggeredBlob {
        @JsonUnwrapped
        private final Blob blob;
        private final Trigger.ChangeType changeType;
    }

    public enum ChangeType {
        CREATE,
        UPDATE
    }
}
