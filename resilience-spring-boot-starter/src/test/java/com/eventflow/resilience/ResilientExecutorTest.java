package com.eventflow.resilience;

import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.core.functions.Either;
import io.github.resilience4j.retry.Retry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.ResourceAccessException;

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
  void enforcesReadTimeoutWhileWaitingForResponseHeaders() throws Exception {
    var settings = new ResilienceProperties.Client(
      null, 250, null, null, null, null, null, null, null, null, null, null, null, null, null);
    var http = configuredClient(settings).httpClient().build();
    var received = new CountDownLatch(1);
    var respond = new CountDownLatch(1);
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      try (exchange) {
        received.countDown();
        // A missing timeout or the 2 s default would allow this response through.
        if (!respond.await(1, TimeUnit.SECONDS)) {
          exchange.sendResponseHeaders(204, -1);
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    });
    server.start();
    try {
      var url = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
      assertThatThrownBy(() -> http.get().uri(url).retrieve().toBodilessEntity())
        .isInstanceOf(ResourceAccessException.class)
        .hasRootCauseInstanceOf(SocketTimeoutException.class);
      assertThat(received.getCount()).isZero();
    } finally {
      respond.countDown();
      server.stop(0);
    }
  }

  @Test
  void retriesTransientFailuresWithExponentialDelaysUntilSuccess() {
    var client = retryClient(0.0);
    var waits = new ArrayList<Duration>();
    retryOf(client).getEventPublisher().onRetry(event -> waits.add(event.getWaitInterval()));
    var attempts = new AtomicInteger();

    var result = client.executeWithRetry(() -> {
      if (attempts.incrementAndGet() < 4) throw new IllegalStateException("transient");
      return "recovered";
    });

    assertThat(result).isEqualTo("recovered");
    assertThat(attempts.get()).isEqualTo(4);
    assertThat(waits).containsExactly(Duration.ofMillis(20), Duration.ofMillis(60), Duration.ofMillis(180));
  }

  @Test
  void appliesConfiguredJitterToExponentialRetryDelays() {
    var interval = retryOf(retryClient(0.25)).getRetryConfig().getIntervalBiFunction();
    var failure = Either.<Throwable, Object>left(new IllegalStateException("transient"));
    // Sample the installed function directly, without sleeping or measuring elapsed time.
    // The third delay is 20 * 3^2 = 180 ms, with a 45 ms margin on either side.
    var delays = new ArrayList<Long>();
    for (int i = 0; i < 256; i++) {
      delays.add(interval.apply(3, failure));
    }
    assertThat(delays).allSatisfy(delay -> assertThat(delay).isBetween(135L, 225L));
    assertThat(delays).anyMatch(delay -> delay < 150L).anyMatch(delay -> delay > 210L);
  }

  private static ResilientExecutor retryClient(double jitter) {
    return configuredClient(new ResilienceProperties.Client(
      null, null, null, null, null, null, null, null, null, 4, 20L, 3.0, jitter, null, null));
  }

  private static Retry retryOf(ResilientExecutor client) {
    // The executor exposes neither the retry events nor the configured interval function.
    return (Retry) ReflectionTestUtils.getField(client, "retry");
  }

  @Test
  void opensCircuitAfterTwoSlowSuccessfulCalls() {
    var client = configuredClient(new ResilienceProperties.Client(
      null, null, 2, 2, null, 100L, 100f, null, null, null, null, null, null, null, null));

    for (int i = 0; i < 2; i++) {
      assertThat(client.circuitBreakerState()).isEqualTo(CircuitBreaker.State.CLOSED);
      assertThat(client.execute(() -> {
        try {
          Thread.sleep(150);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new AssertionError(interrupted);
        }
        return "ok";
      })).isEqualTo("ok");
    }
    assertThat(client.circuitBreakerState()).isEqualTo(CircuitBreaker.State.OPEN);
    assertThatThrownBy(() -> client.execute(() -> "unexpected"))
      .isInstanceOf(CallNotPermittedException.class);
  }

  private static ResilientExecutor configuredClient(ResilienceProperties.Client settings) {
    return new ResilienceClientFactory(new ResilienceProperties(settings, null), null)
      .client("downstream", POLICY);
  }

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
      assertThat(busy.execute(() -> "available")).isEqualTo("available");
    }
  }

  @Test
  void releasesTheOnlyBulkheadPermitAfterFailure() {
    var client = factory.client("failing", POLICY);
    var failure = new IllegalStateException("downstream failure");
    assertThatThrownBy(() -> client.execute(() -> {
      throw failure;
    })).isSameAs(failure);
    assertThat(client.execute(() -> "recovered")).isEqualTo("recovered");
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
