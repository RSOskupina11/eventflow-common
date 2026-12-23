package com.eventflow.etcd.config;

import java.util.List;

public record DynamicSchema(List<DynamicProperty<?>> properties) {
  public DynamicSchema {
    properties = List.copyOf(properties);
    if (properties.stream().map(DynamicProperty::key).distinct().count() != properties.size()) {
      throw new IllegalArgumentException("Duplicate dynamic key");
    }
  }

  public static DynamicSchema of(DynamicProperty<?>... properties) {
    return new DynamicSchema(List.of(properties));
  }
}
