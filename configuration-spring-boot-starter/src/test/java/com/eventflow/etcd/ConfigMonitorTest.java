package com.eventflow.etcd;

import com.eventflow.etcd.autoconfigure.EtcdAutoConfiguration;
import com.eventflow.etcd.client.ConfigMonitor;
import com.eventflow.etcd.client.Source;
import com.eventflow.etcd.config.ConfigurationProvider;
import com.eventflow.etcd.config.DynamicProperty;
import com.eventflow.etcd.config.DynamicSchema;
import org.springframework.mock.env.MockEnvironment;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class ConfigMonitorTest {
  private static final DynamicProperty<Boolean> ENABLED = DynamicProperty.flag("enabled");
  private final Fake source = new Fake();
  private final ConfigurationProvider settings = new ConfigurationProvider(
    new MockEnvironment().withProperty("enabled", "true"),
    DynamicSchema.of(ENABLED));

  @Test
  void disabledByDefault() {
    new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(EtcdAutoConfiguration.class))
      .run(context -> assertTrue(context.getBeansOfType(ConfigMonitor.class).isEmpty()));
  }

  @Test
  void strictStartupClosesFailedClient() {
    assertThrows(IllegalStateException.class, () -> new ConfigMonitor(source, settings, true));
    assertTrue(source.closed);
  }

  @Test
  void optionalStartupRetriesFromDefaults() {
    try (var monitor = new ConfigMonitor(source, settings, false)) {
      assertTrue(settings.getDynamic(ENABLED));
      source.result = new Source.Read(9, Map.of("enabled", "false"));
      await().until(() -> source.watching == 10);
      assertFalse(settings.getDynamic(ENABLED));
    }
  }

  @Test
  void resyncAfterInvalidDataAndBrokenWatch() {
    source.result = new Source.Read(5, Map.of("enabled", "false"));
    try (var monitor = new ConfigMonitor(source, settings, true)) {
      assertEquals(6, source.watching);
      assertFalse(settings.getDynamic(ENABLED));
      source.result = new Source.Read(6, Map.of("enabled", "bad"));
      source.change.run();
      await().until(() -> monitor.state().equals("degraded"));
      assertFalse(settings.getDynamic(ENABLED));
      source.result = new Source.Read(8, Map.of("enabled", "true"));
      await().until(() -> source.watching == 9);
      assertTrue(settings.getDynamic(ENABLED));
      source.result = null;
      source.failure.run();
      await().until(() -> monitor.state().equals("degraded"));
      assertTrue(settings.getDynamic(ENABLED));
      source.result = new Source.Read(100, Map.of("enabled", "false"));
      await().until(() -> source.watching == 101);
      assertFalse(settings.getDynamic(ENABLED));
      assertEquals(1, source.open.get());
    }
    assertEquals(0, source.open.get());
    assertTrue(source.closed);
  }

  @Test
  void readersSeeWholeSnapshots() throws Exception {
    var a = DynamicProperty.longNumber("a", 0, 10000);
    var b = DynamicProperty.longNumber("b", 0, 10000);
    var pair = new ConfigurationProvider(
      new MockEnvironment().withProperty("a", "0").withProperty("b", "0"),
      DynamicSchema.of(a, b));
    try (var pool = Executors.newFixedThreadPool(4)) {
      var readers = java.util.stream.IntStream.range(0, 4).mapToObj(index -> pool.submit(() -> {
        for (int i = 0; i < 100000; i++) {
          var snapshot = pair.snapshot();
          assertEquals(snapshot.get(a), snapshot.get(b));
        }
      })).toList();
      for (int i = 0; i < 10000; i++) {
        pair.update(Map.of("a", "" + i, "b", "" + i));
      }
      for (var reader : readers) reader.get(10, TimeUnit.SECONDS);
    }
  }

  private static class Fake implements Source {
    final AtomicInteger open = new AtomicInteger();
    volatile Read result;
    volatile long watching;
    volatile Runnable change;
    volatile Runnable failure;
    boolean closed;

    public Read read() {
      if (result == null) throw new IllegalStateException();
      return result;
    }

    public AutoCloseable watch(long revision, Runnable changed, Runnable failed) {
      open.incrementAndGet();
      change = changed;
      failure = failed;
      watching = revision;
      return open::decrementAndGet;
    }

    public void close() {
      closed = true;
    }
  }
}
