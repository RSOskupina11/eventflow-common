package com.eventflow.etcd.config;

import java.util.HashMap;
import java.util.Map;

import org.springframework.core.env.Environment;

public final class ConfigurationProvider {
  private final Environment environment;
  private final DynamicSchema schema;
  private final Map<String, Object> defaults;
  private volatile Snapshot current;

  public ConfigurationProvider(Environment environment, DynamicSchema schema) {
    this.environment = environment;
    this.schema = schema;
    // Validate local values even when etcd is enabled. Deletions restore these defaults.
    var defaults = new HashMap<String, Object>();
    for (var property : schema.properties()) {
      defaults.put(property.key(), property.parse(getProperty(property.key(), String.class)));
    }
    this.defaults = Map.copyOf(defaults);
    current = new Snapshot(this.defaults);
  }

  /**
   * Apply one complete prefix read. Only publish after every declared value passes.
   */
  public void update(Map<String, String> values) {
    var next = new HashMap<>(defaults);
    for (var property : schema.properties()) {
      String raw = values.get(property.key());
      if (raw != null) next.put(property.key(), property.parse(raw));
    }
    current = new Snapshot(next);
  }

  /**
   * Always use Spring's property sources, including for keys also declared dynamic.
   */
  public <T> T getProperty(String key, Class<T> type) {
    try {
      return environment.getRequiredProperty(key, type);
    } catch (RuntimeException invalid) {
      throw new IllegalArgumentException("Missing or invalid Spring property: " + key);
    }
  }

  /**
   * Read only the current validated dynamic revision.
   */
  public <T> T getDynamic(DynamicProperty<T> property) {
    return current.get(property);
  }

  public Snapshot snapshot() {
    return current;
  }

  public static final class Snapshot {
    private final Map<String, Object> data;

    private Snapshot(Map<String, Object> data) {
      this.data = Map.copyOf(data);
    }

    public <T> T get(DynamicProperty<T> property) {
      if (!data.containsKey(property.key())) {
        throw new IllegalArgumentException("Undeclared dynamic property: " + property.key());
      }
      return property.type().cast(data.get(property.key()));
    }
  }
}
