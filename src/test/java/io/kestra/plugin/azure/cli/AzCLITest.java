package io.kestra.plugin.azure.cli;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.runner.Process;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

@KestraTest
@EnabledIfEnvironmentVariable(named = "AZURE_CLIENT_ID", matches = ".+", disabledReason = "Needs Azure service principal credentials")
public class AzCLITest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void run() throws Exception {
        String envKey = "MY_KEY";
        String envValue = "MY_VALUE";

        AzCLI execute = AzCLI.builder()
            .id(IdUtils.create())
            .type(AzCLI.class.getName())
            .env(Property.ofValue(Map.of(envKey, envValue)))
            .commands(
                TestsUtils.propertyFromList(
                    List.of(
                        "echo \"::{\\\"outputs\\\":{\\\"{{ inputs.outputName }}\\\":\\\"$" + envKey + "\\\"}}::\""
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(
            runContextFactory, execute, Map.of(
                "envKey", envKey,
                "envValue", envValue,
                "outputName", "customEnv"
            )
        );

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        assertThat(runOutput.getVars().get("customEnv"), is(envValue));
        assertThat(execute.getLoginCommands(runContext), empty());

        // Runs on the host to reuse its Azure CLI login, which a container would not see.
        execute = AzCLI.builder()
            .id(IdUtils.create())
            .type(AzCLI.class.getName())
            .taskRunner(Process.instance())
            .commands(Property.ofValue(List.of("az keyvault list")))
            .build();

        runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }
}
