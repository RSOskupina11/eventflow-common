package com.eventflow.resilience;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.util.HashMap;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@ConfigurationProperties("eventflow.resilience")
@Validated
public record ResilienceProperties(
  @Valid Client defaults,
  @Valid Map<@NotBlank String, Client> clients
) {
  private static final Client BUILT_IN = new Client(
    1000, 2000, 20, 10, 50f, 1500L, 50f, 30000L, 5, 3, 200L, 2.0, 0.5, 25, 0L);

  public ResilienceProperties {
    defaults = defaults == null ? BUILT_IN : defaults.inherit(BUILT_IN);
    Map<String, Client> resolved = new HashMap<>();
    if (clients != null) {
      for (var entry : clients.entrySet()) {
        resolved.put(entry.getKey(), entry.getValue().inherit(defaults));
      }
    }
    clients = Map.copyOf(resolved);
  }

  public Client forClient(String name) {
    return clients.getOrDefault(name, defaults);
  }

  // Nullable binding fields distinguish omitted overrides from explicit zeroes.
  // Spring validates the merged records after the outer constructor completes.
  public record Client(
    @Min(100) @Max(10000) Integer connectTimeoutMs,
    @Min(100) @Max(30000) Integer readTimeoutMs,
    @Min(2) Integer circuitBreakerSlidingWindowSize,
    @Min(1) Integer circuitBreakerMinimumCalls,
    @Min(1) @Max(100) Float circuitBreakerFailureRateThreshold,
    @Min(100) Long circuitBreakerSlowCallDurationMs,
    @Min(1) @Max(100) Float circuitBreakerSlowCallRateThreshold,
    @Min(500) Long circuitBreakerWaitDurationOpenMs,
    @Min(1) Integer circuitBreakerPermittedHalfOpenCalls,
    @Min(1) @Max(5) Integer retryMaxAttempts,
    @Min(10) Long retryInitialIntervalMs,
    @DecimalMin("1.0") Double retryMultiplier,
    @DecimalMin("0.0") @DecimalMax("1.0") Double retryRandomizationFactor,
    @Min(1) Integer bulkheadMaxConcurrentCalls,
    @Min(0) Long bulkheadMaxWaitMs
  ) {
    private Client inherit(Client base) {
      return new Client(
        connectTimeoutMs != null ? connectTimeoutMs : base.connectTimeoutMs,
        readTimeoutMs != null ? readTimeoutMs : base.readTimeoutMs,
        circuitBreakerSlidingWindowSize != null ? circuitBreakerSlidingWindowSize : base.circuitBreakerSlidingWindowSize,
        circuitBreakerMinimumCalls != null ? circuitBreakerMinimumCalls : base.circuitBreakerMinimumCalls,
        circuitBreakerFailureRateThreshold != null ? circuitBreakerFailureRateThreshold : base.circuitBreakerFailureRateThreshold,
        circuitBreakerSlowCallDurationMs != null ? circuitBreakerSlowCallDurationMs : base.circuitBreakerSlowCallDurationMs,
        circuitBreakerSlowCallRateThreshold != null ? circuitBreakerSlowCallRateThreshold : base.circuitBreakerSlowCallRateThreshold,
        circuitBreakerWaitDurationOpenMs != null ? circuitBreakerWaitDurationOpenMs : base.circuitBreakerWaitDurationOpenMs,
        circuitBreakerPermittedHalfOpenCalls != null ? circuitBreakerPermittedHalfOpenCalls : base.circuitBreakerPermittedHalfOpenCalls,
        retryMaxAttempts != null ? retryMaxAttempts : base.retryMaxAttempts,
        retryInitialIntervalMs != null ? retryInitialIntervalMs : base.retryInitialIntervalMs,
        retryMultiplier != null ? retryMultiplier : base.retryMultiplier,
        retryRandomizationFactor != null ? retryRandomizationFactor : base.retryRandomizationFactor,
        bulkheadMaxConcurrentCalls != null ? bulkheadMaxConcurrentCalls : base.bulkheadMaxConcurrentCalls,
        bulkheadMaxWaitMs != null ? bulkheadMaxWaitMs : base.bulkheadMaxWaitMs
      );
    }
  }
}
