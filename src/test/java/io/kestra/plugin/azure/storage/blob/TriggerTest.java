package io.kestra.plugin.azure.storage.blob;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.StatefulTriggerInterface;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.shared.storage.blob.models.Blob;
import io.kestra.plugin.azure.storage.blob.abstracts.ActionInterface;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class TriggerTest extends AbstractTest {
    @Test
    void deleteAction() throws Exception {
        String prefix = "trigger/storage-listen";

        Trigger trigger = Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .prefix(Property.ofValue(prefix))
            .action(Property.ofValue(ActionInterface.Action.DELETE))
            .on(Property.ofValue(StatefulTriggerInterface.On.CREATE))
            .interval(Duration.ofSeconds(10))
            .build();

        upload(prefix);
        upload(prefix);

        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);
        Optional<Execution> execution = trigger.evaluate(context.getKey(), context.getValue().context());

        assertThat(execution.isPresent(), is(true));

        @SuppressWarnings("unchecked")
        java.util.List<Blob> blobs = (java.util.List<Blob>) execution.get().getTrigger().getVariables().get("blobs");
        assertThat(blobs.size(), is(2));

        // action DELETE must have removed everything it matched
        List listTask = list()
            .prefix(Property.ofValue(prefix))
            .build();
        int remainingFilesOnBucket = listTask.run(runContext(listTask))
            .getBlobs()
            .size();
        assertThat(remainingFilesOnBucket, is(0));
    }

    @Test
    void moveCollisionFailsBeforeBlobsAreMarkedSeen() throws Exception {
        var id = IdUtils.create();

        for (var folder : new String[] { "a", "b" }) {
            var uploadTask = Upload.builder()
                .id(IdUtils.create())
                .type(Upload.class.getName())
                .endpoint(Property.ofValue(storageEndpoint))
                .connectionString(Property.ofValue(connectionString))
                .container(Property.ofValue(container))
                .from(Property.ofValue(upload().toString()))
                .name(Property.ofValue("trigger/collision-" + id + "/" + folder + "/report.yml"))
                .build();
            uploadTask.run(runContext(uploadTask));
        }

        Trigger trigger = Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .regexp(Property.ofValue(".*collision-" + id + ".*"))
            .action(Property.ofValue(ActionInterface.Action.MOVE))
            .moveTo(Copy.CopyObject.builder().name(Property.ofValue("archive-" + id)).build())
            .on(Property.ofValue(StatefulTriggerInterface.On.CREATE))
            .interval(Duration.ofSeconds(10))
            .build();

        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);

        // Second poll must fail again: a first failed poll must not have marked the blobs as seen.
        assertThrows(IllegalStateException.class, () -> trigger.evaluate(context.getKey(), context.getValue().context()));
        assertThrows(IllegalStateException.class, () -> trigger.evaluate(context.getKey(), context.getValue().context()));
    }

    @Test
    void noneAction() throws Exception {
        String prefix = "trigger/none-action-storage-listen";

        Trigger trigger = Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .prefix(Property.ofValue(prefix))
            .action(Property.ofValue(ActionInterface.Action.NONE))
            .on(Property.ofValue(StatefulTriggerInterface.On.CREATE))
            .interval(Duration.ofSeconds(10))
            .build();

        try {
            upload(prefix);
            upload(prefix);

            Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);
            Optional<Execution> execution = trigger.evaluate(context.getKey(), context.getValue().context());

            assertThat(execution.isPresent(), is(true));

            @SuppressWarnings("unchecked")
            java.util.List<Blob> blobs = (java.util.List<Blob>) execution.get().getTrigger().getVariables().get("blobs");
            assertThat(blobs.size(), is(2));

            // action NONE must leave the blobs in place
            List listTask = list()
                .prefix(Property.ofValue(prefix))
                .build();
            int remainingFilesOnBucket = listTask.run(runContext(listTask))
                .getBlobs()
                .size();
            assertThat(remainingFilesOnBucket, is(2));
        } finally {
            DeleteList cleaner = deleteDir(prefix).build();
            cleaner.run(runContext(cleaner));
        }
    }

    @Test
    void shouldExecuteOnCreate() throws Exception {
        Trigger trigger = Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .prefix(Property.ofValue("trigger/blob/on-create"))
            .action(Property.ofValue(ActionInterface.Action.NONE))
            .on(Property.ofValue(StatefulTriggerInterface.On.CREATE))
            .interval(Duration.ofSeconds(10))
            .build();

        upload("trigger/blob/on-create");

        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);
        Optional<Execution> execution = trigger.evaluate(context.getKey(), context.getValue().context());

        assertThat(execution.isPresent(), is(true));
    }

    @Test
    void shouldExecuteOnUpdate() throws Exception {
        var output = upload("trigger/blob/on-update");

        Trigger trigger = Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .prefix(Property.ofValue("trigger/blob/on-update"))
            .action(Property.ofValue(ActionInterface.Action.NONE))
            .on(Property.ofValue(StatefulTriggerInterface.On.UPDATE))
            .interval(Duration.ofSeconds(10))
            .build();

        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);

        trigger.evaluate(context.getKey(), context.getValue().context());

        update(output.getBlob().getName());
        Thread.sleep(2000);

        Optional<Execution> execution = trigger.evaluate(context.getKey(), context.getValue().context());
        assertThat(execution.isPresent(), is(true));
    }

    @Test
    void shouldExecuteOnCreateOrUpdate() throws Exception {
        Trigger trigger = Trigger.builder()
            .id("blob-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .prefix(Property.ofValue("trigger/blob/on-create-or-update"))
            .action(Property.ofValue(ActionInterface.Action.NONE))
            .interval(Duration.ofSeconds(10))
            .build();

        var output = upload("trigger/blob/on-create-or-update/");

        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);

        Optional<Execution> createExecution = trigger.evaluate(context.getKey(), context.getValue().context());
        assertThat(createExecution.isPresent(), is(true));

        update(output.getBlob().getName());
        Thread.sleep(2000);

        Optional<Execution> updateExecution = trigger.evaluate(context.getKey(), context.getValue().context());
        assertThat(updateExecution.isPresent(), is(true));
    }

    @Test
    void shouldFireBlobsBeyondMaxFilesOnLaterPollsWhenActionIsNone() throws Exception {
        var prefix = "trigger/max-files-%s".formatted(IdUtils.create());
        var uploaded = new HashSet<String>();
        for (var i = 0; i < 3; i++) {
            uploaded.add(upload(prefix).getBlob().getName());
        }

        var trigger = maxFilesTrigger(prefix);
        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);

        var fired = new HashSet<String>();
        for (var i = 0; i < 3; i++) {
            var blobs = firedBlobs(trigger, context);
            assertThat(blobs.size(), is(1));
            fired.add(blobs.getFirst().get("name").toString());
        }
        assertThat(fired, is(uploaded));
        assertThat(firedBlobs(trigger, context).isEmpty(), is(true));

        var added = upload(prefix).getBlob().getName();
        var blobs = firedBlobs(trigger, context);
        assertThat(blobs.size(), is(1));
        assertThat(blobs.getFirst().get("name"), is(added));
    }

    @Test
    void shouldFireUpdatesBeyondMaxFilesOnLaterPolls() throws Exception {
        var prefix = "trigger/max-files-update-%s".formatted(IdUtils.create());
        var first = upload(prefix).getBlob().getName();
        var second = upload(prefix).getBlob().getName();

        var trigger = maxFilesTrigger(prefix);
        Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context = TestsUtils.mockTrigger(runContextFactory, trigger);
        firedBlobs(trigger, context);
        firedBlobs(trigger, context);

        update(first);
        update(second);
        Thread.sleep(2000);

        for (var i = 0; i < 2; i++) {
            var blobs = firedBlobs(trigger, context);
            assertThat(blobs.size(), is(1));
            assertThat(blobs.getFirst().get("changeType"), is("UPDATE"));
        }
        assertThat(firedBlobs(trigger, context).isEmpty(), is(true));
    }

    private Trigger maxFilesTrigger(String prefix) {
        return Trigger.builder()
            .id("blob-%s".formatted(IdUtils.create()))
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(storageEndpoint))
            .connectionString(Property.ofValue(connectionString))
            .container(Property.ofValue(container))
            .prefix(Property.ofValue(prefix))
            .action(Property.ofValue(ActionInterface.Action.NONE))
            .maxFiles(Property.ofValue(1))
            .interval(Duration.ofSeconds(10))
            .build();
    }

    @SuppressWarnings("unchecked")
    private static java.util.List<Map<String, Object>> firedBlobs(Trigger trigger, Map.Entry<ConditionContext, io.kestra.core.scheduler.model.TriggerState> context) throws Exception {
        var execution = trigger.evaluate(context.getKey(), context.getValue().context());
        if (execution.isEmpty()) {
            return java.util.List.of();
        }
        return (java.util.List<Map<String, Object>>) execution.get().getTrigger().getVariables().get("blobs");
    }
}
