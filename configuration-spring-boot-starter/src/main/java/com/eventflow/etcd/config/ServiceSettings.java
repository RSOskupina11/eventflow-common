package com.eventflow.etcd.config;

public abstract class ServiceSettings {
  private final ConfigurationProvider configuration;

  protected ServiceSettings(ConfigurationProvider configuration) {
    this.configuration = configuration;
  }

  protected final <T> T getProperty(String key, Class<T> type) {
    return configuration.getProperty(key, type);
  }

  protected final <T> T getDynamic(DynamicProperty<T> property) {
    return configuration.getDynamic(property);
  }

  /**
   * Capture one revision for a group of related dynamic reads.
   */
  protected final ConfigurationProvider.Snapshot getDynamic() {
    return configuration.snapshot();
  }
}
