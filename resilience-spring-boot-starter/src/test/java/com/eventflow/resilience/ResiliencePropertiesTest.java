package com.eventflow.resilience;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class ResiliencePropertiesTest {
  private final ApplicationContextRunner context = new ApplicationContextRunner()
    .withConfiguration(AutoConfigurations.of(ResilienceAutoConfiguration.class));

  @Test
  void suppliesAllDefaultsWithoutExternalConfiguration() {
    context.run(ctx -> {
      assertThat(ctx).hasSingleBean(ResilienceClientFactory.class);
      var baseline = ctx.getBean(ResilienceProperties.class).forClient("unconfigured");
      assertThat(baseline).isEqualTo(new ResilienceProperties.Client(
        1000, 2000, 20, 10, 50f, 1500L, 50f, 30000L, 5, 3, 200L, 2.0, 0.5, 25, 0L));
    });
  }

  @Test
  void mergesPartialOverridesAndKeepsExplicitZeroes() {
    context.withPropertyValues(
      "eventflow.resilience.defaults.read-timeout-ms=3500",
      "eventflow.resilience.defaults.bulkhead-max-wait-ms=50",
      "eventflow.resilience.defaults.retry-max-attempts=2",
      "eventflow.resilience.clients.first-api.read-timeout-ms=4500",
      "eventflow.resilience.clients.first-api.bulkhead-max-wait-ms=0",
      "eventflow.resilience.clients.second.retry-max-attempts=1"
    ).run(ctx -> {
      var properties = ctx.getBean(ResilienceProperties.class);
      var first = properties.forClient("first-api");
      assertThat(first.connectTimeoutMs()).isEqualTo(1000);
      assertThat(first.readTimeoutMs()).isEqualTo(4500);
      assertThat(first.bulkheadMaxWaitMs()).isZero();
      assertThat(first.retryMaxAttempts()).isEqualTo(2);
      assertThat(properties.forClient("second").readTimeoutMs()).isEqualTo(3500);
      assertThat(properties.forClient("second").retryMaxAttempts()).isOne();
      assertThat(properties.forClient("third").bulkheadMaxWaitMs()).isEqualTo(50L);
    });
  }

  @Test
  void rejectsInvalidDefaultsAndUnusedClientOverridesAtStartup() {
    for (String invalid : new String[]{
      "defaults.connect-timeout-ms=99",
      "defaults.retry-max-attempts=6",
      "clients.unused.read-timeout-ms=30001",
      "clients.unused.retry-randomization-factor=1.1",
      "clients.unused.circuit-breaker-failure-rate-threshold=0",
      "clients.unused.bulkhead-max-concurrent-calls=0"
    }) {
      context.withPropertyValues("eventflow.resilience." + invalid)
        .run(ctx -> assertThat(ctx).hasFailed());
    }
  }
}
