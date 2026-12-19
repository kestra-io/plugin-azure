package io.kestra.plugin.azure.synapse;

import io.kestra.core.models.property.Property;
import io.kestra.plugin.azure.shared.AzureIdentityConnectionInterface;

public interface SynapseConnectionInterface extends AzureIdentityConnectionInterface {
    Property<String> getEndpoint();

    Property<String> getDatabase();

    Property<String> getUsername();

    Property<String> getPassword();
}