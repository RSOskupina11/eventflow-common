package com.eventflow.etcd;

import com.eventflow.etcd.autoconfigure.EtcdAutoConfiguration;
import com.eventflow.etcd.client.ConfigMonitor;
import com.eventflow.etcd.config.ConfigurationProvider;
import com.eventflow.etcd.config.DynamicProperty;
import com.eventflow.etcd.config.DynamicSchema;
import com.eventflow.etcd.config.ServiceSettings;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.MapPropertySource;
import org.springframework.mock.env.MockEnvironment;

import static org.junit.jupiter.api.Assertions.*;

class ConfigurationProviderTest {
  private static final DynamicProperty<Boolean> ENABLED = DynamicProperty.flag("feature.enabled");
  private static final DynamicProperty<Integer> LIMIT = DynamicProperty.integer("feature.limit", 1, 100);
  private final ApplicationContextRunner context = new ApplicationContextRunner()
    .withConfiguration(AutoConfigurations.of(EtcdAutoConfiguration.class))
    .withUserConfiguration(ExampleSettings.class)
    .withPropertyValues("eventflow.etcd.enabled=false", "feature.enabled=true", "feature.limit=10",
      "connection.password=${DB_SECRET}", "DB_SECRET=local-test-value", "server.port=8123");

  @Test
  void disabledUsesSpringAndValidatesDefaults() {
    context.run(ctx -> {
      assertTrue(ctx.getBeansOfType(ConfigMonitor.class).isEmpty());
      assertEquals(10, ctx.getBean(ExampleSettings.class).limit());
      assertTrue(ctx.getBean(ExampleSettings.class).enabled());
    });
    context.withPropertyValues("feature.limit=101").run(ctx -> assertNotNull(ctx.getStartupFailure()));
    context.withPropertyValues("feature.enabled=maybe").run(ctx -> assertNotNull(ctx.getStartupFailure()));
  }

  @Test
  void onlyDeclaredKeysChangeOnTheSameBean() {
    context.run(ctx -> {
      var provider = ctx.getBean(ConfigurationProvider.class);
      var settings = ctx.getBean(ExampleSettings.class);
      var before = provider.snapshot();
      provider.update(Map.of("feature.enabled", "false", "feature.limit", "30",
        "connection.password", "ignored", "DB_SECRET", "ignored", "server.port", "99"));
      assertSame(settings, ctx.getBean(ExampleSettings.class));
      assertEquals("local-test-value", settings.credential());
      assertEquals(8123, provider.getProperty("server.port", Integer.class).intValue());
      assertFalse(settings.enabled());
      assertEquals(30, settings.limit());
      assertEquals(10, settings.localLimit());
      assertTrue(provider.getProperty("feature.enabled", Boolean.class));
      assertThrows(IllegalArgumentException.class,
        () -> provider.getDynamic(DynamicProperty.flag("connection.password")));
      assertTrue(before.get(ENABLED));
      assertEquals(10, before.get(LIMIT).intValue());
      var valid = provider.snapshot();
      assertThrows(IllegalArgumentException.class, () -> provider.update(
        Map.of("feature.enabled", "true", "feature.limit", "101")));
      assertSame(valid, provider.snapshot());
      assertFalse(settings.enabled());
      provider.update(Map.of());
      assertEquals(10, settings.limit());
      assertTrue(settings.enabled());
    });
  }

  @Test
  void springPrecedenceAndDynamicRevisionsAreIndependent() {
    var environment = new MockEnvironment()
      .withProperty("feature.limit", "10")
      .withProperty("connection.password", "${DB_SECRET}")
      .withProperty("DB_SECRET", "test-default");
    environment.getPropertySources().addFirst(new MapPropertySource("overrides",
      Map.of("feature.limit", "15", "DB_SECRET", "test-override")));
    var provider = new ConfigurationProvider(environment, DynamicSchema.of(LIMIT));
    var settings = new ExampleSettings(provider);

    assertEquals(15, settings.localLimit());
    assertEquals(15, settings.limit());
    assertEquals("test-override", settings.credential());
    provider.update(Map.of("feature.limit", "40", "DB_SECRET", "ignored"));
    assertEquals(15, settings.localLimit());
    assertEquals(40, settings.limit());
    assertEquals("test-override", settings.credential());

    environment.getPropertySources().remove("overrides");
    assertEquals(10, settings.localLimit());
    assertEquals("test-default", settings.credential());
    assertEquals(40, settings.limit());
    provider.update(Map.of());
    // A deletion restores the validated startup default, independent of later Spring changes.
    assertEquals(15, settings.limit());
    assertEquals(10, settings.localLimit());
  }

  @Test
  void missingKeysNeverCrossSources() {
    var environment = new MockEnvironment().withProperty("static.only", "true");
    assertThrows(IllegalArgumentException.class,
      () -> new ConfigurationProvider(environment, DynamicSchema.of(LIMIT)));
    environment.getPropertySources().addFirst(new MapPropertySource("bootstrap",
      Map.of("feature.limit", "10")));
    var provider = new ConfigurationProvider(environment, DynamicSchema.of(LIMIT));
    provider.update(Map.of("feature.limit", "27", "unknown", "ignored"));
    environment.getPropertySources().remove("bootstrap");

    assertEquals(27, provider.getDynamic(LIMIT).intValue());
    assertThrows(IllegalArgumentException.class, () -> provider.getProperty("feature.limit", Integer.class));
    assertTrue(provider.getProperty("static.only", Boolean.class));
    assertThrows(IllegalArgumentException.class, () -> provider.getDynamic(DynamicProperty.flag("static.only")));
    assertThrows(IllegalArgumentException.class, () -> provider.getProperty("unknown", String.class));
    assertThrows(IllegalArgumentException.class, () -> provider.getDynamic(DynamicProperty.flag("unknown")));
  }

  @Test
  void conversionFailureDoesNotRevealInput() {
    var provider = new ConfigurationProvider(
      new MockEnvironment().withProperty("credential", "sensitive-test-value"), DynamicSchema.of());
    var failure = assertThrows(IllegalArgumentException.class,
      () -> provider.getProperty("credential", Integer.class));
    assertFalse(failure.toString().contains("sensitive-test-value"));
    assertNull(failure.getCause());
    assertFalse(provider.toString().contains("sensitive-test-value"));
  }

  static class ExampleSettings extends ServiceSettings {
    ExampleSettings(ConfigurationProvider configuration) {
      super(configuration);
    }

    @Bean
    static DynamicSchema schema() {
      return DynamicSchema.of(ENABLED, LIMIT);
    }

    int localLimit() {
      return getProperty("feature.limit", Integer.class);
    }

    int limit() {
      return getDynamic(LIMIT);
    }

    boolean enabled() {
      return getDynamic(ENABLED);
    }

    String credential() {
      return getProperty("connection.password", String.class);
    }
  }
}
