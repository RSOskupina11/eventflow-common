package com.eventflow.resilience;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;

import java.time.Duration;
import java.util.function.Supplier;

import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * One shared set of limits and failure counters per downstream dependency.
 */
public final class ResilientExecutor {
  private final ResilienceProperties.Client settings;
  private final CircuitBreaker breaker;
  private final Retry retry;
  private final Bulkhead bulkhead;

  ResilientExecutor(ResilienceProperties.Client settings, CircuitBreaker breaker, Retry retry, Bulkhead bulkhead) {
    this.settings = settings;
    this.breaker = breaker;
    this.retry = retry;
    this.bulkhead = bulkhead;
  }

  public RestClient.Builder httpClient() {
    var requests = new SimpleClientHttpRequestFactory();
    requests.setConnectTimeout(Duration.ofMillis(settings.connectTimeoutMs()));
    requests.setReadTimeout(Duration.ofMillis(settings.readTimeoutMs()));
    return RestClient.builder().requestFactory(requests);
  }

  public CircuitBreaker.State circuitBreakerState() {
    return breaker.getState();
  }

  /**
   * Single attempt, including for operations that cannot safely be repeated.
   */
  public <T> T execute(Supplier<T> operation) {
    return breaker.executeSupplier(Bulkhead.decorateSupplier(bulkhead, operation));
  }

  /**
   * Opt in only for operations safe to repeat. Each attempt re-enters both guards.
   */
  public <T> T executeWithRetry(Supplier<T> operation) {
    return retry.executeSupplier(() -> execute(operation));
  }
}
