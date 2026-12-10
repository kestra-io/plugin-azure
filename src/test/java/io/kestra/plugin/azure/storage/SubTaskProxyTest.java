package io.kestra.plugin.azure.storage;

import java.util.List;

import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.azure.proxy.FakeProxy;
import io.kestra.plugin.azure.shared.storage.blob.models.Blob;
import io.kestra.plugin.azure.storage.adls.Reads;
import io.kestra.plugin.azure.storage.blob.Copy;
import io.kestra.plugin.azure.storage.blob.Downloads;
import io.kestra.plugin.azure.storage.blob.Trigger;
import io.kestra.plugin.azure.storage.blob.abstracts.ActionInterface;
import io.kestra.plugin.azure.storage.blob.services.BlobService;

import jakarta.inject.Inject;

import static io.kestra.plugin.azure.proxy.FakeProxy.PASSWORD;
import static io.kestra.plugin.azure.proxy.FakeProxy.USER;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class SubTaskProxyTest {
    private static final String KEY = "dGVzdC1rZXk=";

    @Inject
    RunContextFactory runContextFactory;

    @Test
    void blobDownloadsListsThroughTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = Downloads.builder()
                .id("downloads-" + IdUtils.create())
                .type(Downloads.class.getName())
                .endpoint(Property.ofValue("http://account.blob.core.windows.net"))
                .sharedKeyAccountName(Property.ofValue("account"))
                .sharedKeyAccountAccessKey(Property.ofValue(KEY))
                .container(Property.ofValue("container"))
                .action(Property.ofValue(ActionInterface.Action.NONE))
                .proxy(proxy.configuration(PASSWORD))
                .build();

            proxy.awaitAuthenticated(() -> task.run(runContextFactory.of()));

            assertTrue(proxy.authenticatedRequests.contains("CONNECT account.blob.core.windows.net:80"), proxy.allRequests.toString());
        }
    }

    @Test
    void blobArchiveDeleteGoesThroughTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var trigger = Trigger.builder()
                .id("trigger-" + IdUtils.create())
                .type(Trigger.class.getName())
                .endpoint(Property.ofValue("http://account.blob.core.windows.net"))
                .sharedKeyAccountName(Property.ofValue("account"))
                .sharedKeyAccountAccessKey(Property.ofValue(KEY))
                .build();
            var blob = Blob.builder().container("container").name("file.txt").build();

            proxy.awaitAuthenticated(() -> {
                BlobService.archive(List.of(blob), ActionInterface.Action.DELETE, null, List.of(), runContextFactory.of(), trigger, trigger, proxy.configuration(PASSWORD));
                return null;
            });

            assertTrue(proxy.authenticatedRequests.contains("CONNECT account.blob.core.windows.net:80"), proxy.allRequests.toString());
        }
    }

    @Test
    void blobArchiveMoveCopiesThroughTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var trigger = Trigger.builder()
                .id("trigger-" + IdUtils.create())
                .type(Trigger.class.getName())
                .endpoint(Property.ofValue("http://account.blob.core.windows.net"))
                .sharedKeyAccountName(Property.ofValue("account"))
                .sharedKeyAccountAccessKey(Property.ofValue(KEY))
                .build();
            var blob = Blob.builder().container("container").name("file.txt").build();
            var moveTo = Copy.CopyObject.builder().container(Property.ofValue("archive")).build();

            proxy.awaitAuthenticated(() -> {
                BlobService.archive(List.of(blob), ActionInterface.Action.MOVE, moveTo, List.of(Pair.of(blob, "moved/file.txt")), runContextFactory.of(), trigger, trigger, proxy.configuration(PASSWORD));
                return null;
            });

            assertTrue(proxy.authenticatedRequests.contains("CONNECT account.blob.core.windows.net:80"), proxy.allRequests.toString());
        }
    }

    @Test
    void adlsReadsListsThroughTheProxy() throws Exception {
        try (var proxy = new FakeProxy(USER, PASSWORD)) {
            var task = Reads.builder()
                .id("reads-" + IdUtils.create())
                .type(Reads.class.getName())
                .endpoint(Property.ofValue("http://account.dfs.core.windows.net"))
                .sharedKeyAccountName(Property.ofValue("account"))
                .sharedKeyAccountAccessKey(Property.ofValue(KEY))
                .fileSystem(Property.ofValue("fs"))
                .directoryPath(Property.ofValue("dir"))
                .proxy(proxy.configuration(PASSWORD))
                .build();

            proxy.awaitAuthenticated(() -> task.run(runContextFactory.of()));

            assertTrue(proxy.authenticatedRequests.contains("CONNECT account.dfs.core.windows.net:80"), proxy.allRequests.toString());
        }
    }
}
