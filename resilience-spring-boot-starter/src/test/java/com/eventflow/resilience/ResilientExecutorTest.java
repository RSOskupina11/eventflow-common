package com.eventflow.resilience;

import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ResilientExecutorTest {
  private static final ResilienceClientFactory.Policy POLICY = new ResilienceClientFactory.Policy(
    error -> error instanceof IllegalStateException,
    error -> error instanceof IllegalArgumentException);

  private final ResilienceProperties properties = new ResilienceProperties(
    new ResilienceProperties.Client(
      null, null, 4, 2, null, null, null, null, null, 3, 10L, null, null, 1, null), null);
  private final ResilienceClientFactory factory = new ResilienceClientFactory(properties, null);

  @Test
  void retriesOptedInFailuresAndCountsEachAttemptAgainstTheBreaker() {
    var client = factory.client("first", POLICY);
    var calls = new AtomicInteger();
    assertThatThrownBy(() -> client.executeWithRetry(() -> {
      calls.incrementAndGet();
      throw new IllegalStateException();
    })).isInstanceOf(CallNotPermittedException.class);
    assertThat(calls.get()).isEqualTo(2);
    assertThat(client.circuitBreakerState()).isEqualTo(CircuitBreaker.State.OPEN);
    var other = factory.client("second", POLICY);
    assertThat(other.circuitBreakerState()).isEqualTo(CircuitBreaker.State.CLOSED);
    assertThat(other.execute(() -> "available")).isEqualTo("available");
  }

  @Test
  void singleAttemptDoesNotReplayUnsafeOperations() {
    var calls = new AtomicInteger();
    assertThatThrownBy(() -> factory.client("write", POLICY).execute(() -> {
      calls.incrementAndGet();
      throw new IllegalStateException();
    })).isInstanceOf(IllegalStateException.class);
    assertThat(calls.get()).isOne();
  }

  @Test
  void ignoredOutcomesAreNeitherRetriedNorRecordedAsBreakerFailures() {
    var client = factory.client("lookup", POLICY);
    var calls = new AtomicInteger();
    for (int i = 0; i < 5; i++) {
      assertThatThrownBy(() -> client.executeWithRetry(() -> {
        calls.incrementAndGet();
        throw new IllegalArgumentException();
      })).isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(calls.get()).isEqualTo(5);
    assertThat(client.circuitBreakerState()).isEqualTo(CircuitBreaker.State.CLOSED);
  }

  @Test
  void oneSaturatedClientDoesNotBlockAnother() throws Exception {
    var busy = factory.client("busy", POLICY);
    var started = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    try (var pool = Executors.newSingleThreadExecutor()) {
      var running = pool.submit(() -> busy.execute(() -> {
        started.countDown();
        try {
          return release.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return false;
        }
      }));
      try {
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(() -> busy.executeWithRetry(() -> "unexpected"))
          .isInstanceOf(BulkheadFullException.class);
        assertThat(factory.client("free", POLICY).execute(() -> "ok")).isEqualTo("ok");
      } finally {
        release.countDown();
      }
      assertThat(running.get(3, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void sharesInstancesAndRegistersMetricsOnce() {
    var meters = new SimpleMeterRegistry();
    var measured = new ResilienceClientFactory(properties, meters);
    var client = measured.client("first-api", "firstApi", POLICY);
    var attempts = new AtomicInteger();
    assertThat(client.executeWithRetry(() -> {
      if (attempts.incrementAndGet() == 1) throw new IllegalStateException();
      return "ok";
    })).isEqualTo("ok");
    assertThat(attempts.get()).isEqualTo(2);
    int count = meters.getMeters().size();
    assertThat(measured.client("first-api", "firstApi", POLICY)).isSameAs(client);
    assertThat(meters.getMeters()).hasSize(count);
    for (String prefix : new String[]{"resilience4j.circuitbreaker.", "resilience4j.retry.", "resilience4j.bulkhead."}) {
      assertThat(meters.getMeters()).anyMatch(meter -> meter.getId().getName().startsWith(prefix)
        && "firstApi".equals(meter.getId().getTag("name")));
    }
    assertThatThrownBy(() -> measured.client("another", "firstApi", POLICY))
      .isInstanceOf(IllegalArgumentException.class);

  }
}
