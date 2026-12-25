package com.eventflow.resilience;

import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.micrometer.tagged.TaggedBulkheadMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedRetryMetrics;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

public final class ResilienceClientFactory {
  private final ResilienceProperties properties;
  private final Map<String, Registration> clients = new HashMap<>();
  private final CircuitBreakerRegistry breakers = CircuitBreakerRegistry.ofDefaults();
  private final RetryRegistry retries = RetryRegistry.ofDefaults();
  private final BulkheadRegistry bulkheads = BulkheadRegistry.ofDefaults();

  public ResilienceClientFactory(ResilienceProperties properties, MeterRegistry meters) {
    this.properties = properties;
    if (meters != null) {
      TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(breakers).bindTo(meters);
      TaggedRetryMetrics.ofRetryRegistry(retries).bindTo(meters);
      TaggedBulkheadMetrics.ofBulkheadRegistry(bulkheads).bindTo(meters);
    }
  }

  public ResilientExecutor client(String name, Policy policy) {
    return client(name, name, policy);
  }

  /**
   * Register at client construction. An explicit instance name preserves existing metric labels.
   */
  public synchronized ResilientExecutor client(String name, String instanceName, Policy policy) {
    if (name.isBlank() || instanceName.isBlank()) throw new IllegalArgumentException("Blank client name");
    Registration existing = clients.get(name);
    if (existing != null) {
      if (!existing.instanceName().equals(instanceName) || !existing.policy().equals(policy)) {
        throw new IllegalArgumentException("Conflicting registration for " + name);
      }
      return existing.executor();
    }
    if (clients.values().stream().anyMatch(client -> client.instanceName().equals(instanceName))) {
      throw new IllegalArgumentException("Duplicate resilience instance " + instanceName);
    }
    var config = properties.forClient(name);
    var breaker = CircuitBreakerConfig.custom()
      .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
      .slidingWindowSize(config.circuitBreakerSlidingWindowSize())
      .minimumNumberOfCalls(config.circuitBreakerMinimumCalls())
      .failureRateThreshold(config.circuitBreakerFailureRateThreshold())
      .slowCallDurationThreshold(Duration.ofMillis(config.circuitBreakerSlowCallDurationMs()))
      .slowCallRateThreshold(config.circuitBreakerSlowCallRateThreshold())
      .waitDurationInOpenState(Duration.ofMillis(config.circuitBreakerWaitDurationOpenMs()))
      .permittedNumberOfCallsInHalfOpenState(config.circuitBreakerPermittedHalfOpenCalls())
      .ignoreException(error ->
        error instanceof BulkheadFullException
          || policy.ignoreForBreaker().test(error))
      .build();
    var retry = RetryConfig.custom()
      .maxAttempts(config.retryMaxAttempts())
      .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(
        config.retryInitialIntervalMs(), config.retryMultiplier(), config.retryRandomizationFactor()))
      .retryOnException(error -> !(error instanceof CallNotPermittedException)
        && !(error instanceof BulkheadFullException) && policy.retryable().test(error))
      .build();
    var bulkhead = BulkheadConfig.custom()
      .maxConcurrentCalls(config.bulkheadMaxConcurrentCalls())
      .maxWaitDuration(Duration.ofMillis(config.bulkheadMaxWaitMs()))
      .build();

    var executor = new ResilientExecutor(config, breakers.circuitBreaker(instanceName, breaker),
      retries.retry(instanceName, retry), bulkheads.bulkhead(instanceName, bulkhead));
    clients.put(name, new Registration(instanceName, policy, executor));
    return executor;
  }

  public record Policy(Predicate<Throwable> retryable, Predicate<Throwable> ignoreForBreaker) {
    public Policy {
      Objects.requireNonNull(retryable);
      Objects.requireNonNull(ignoreForBreaker);
    }
  }

  private record Registration(String instanceName, Policy policy, ResilientExecutor executor) {
  }
}
