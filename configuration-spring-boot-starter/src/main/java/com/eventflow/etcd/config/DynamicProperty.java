package com.eventflow.etcd.config;

import java.util.Objects;
import java.util.function.Function;

/**
 * An exact, non-secret key and its parser. Parsers must return immutable values.
 */
public record DynamicProperty<T>(String key, Class<T> type, Function<String, T> parser) {
  public DynamicProperty {
    if (key == null || key.isBlank()) throw new IllegalArgumentException("Empty dynamic key");
    Objects.requireNonNull(type);
    Objects.requireNonNull(parser);
  }

  public static DynamicProperty<Boolean> flag(String key) {
    return new DynamicProperty<>(key, Boolean.class, value -> {
      if ("true".equalsIgnoreCase(value)) return true;
      if ("false".equalsIgnoreCase(value)) return false;
      throw new IllegalArgumentException(key);
    });
  }

  public static DynamicProperty<Integer> integer(String key, int min, int max) {
    return new DynamicProperty<>(key, Integer.class, value -> Math.toIntExact(range(value, min, max)));
  }

  public static DynamicProperty<Long> longNumber(String key, long min, long max) {
    return new DynamicProperty<>(key, Long.class, value -> range(value, min, max));
  }

  private static long range(String value, long min, long max) {
    long number = Long.parseLong(value);
    if (number < min || number > max) throw new IllegalArgumentException();
    return number;
  }

  T parse(String value) {
    try {
      return type.cast(Objects.requireNonNull(parser.apply(value)));
    } catch (RuntimeException invalid) {
      // Conversion exceptions can contain the raw value.
      throw new IllegalArgumentException("Invalid dynamic property: " + key);
    }
  }
}
