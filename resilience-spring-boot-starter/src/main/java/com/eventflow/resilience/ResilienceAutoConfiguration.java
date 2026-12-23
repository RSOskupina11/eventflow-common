package com.eventflow.resilience;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@EnableConfigurationProperties(ResilienceProperties.class)
public class ResilienceAutoConfiguration {
  @Bean
  @ConditionalOnMissingBean
  ResilienceClientFactory resilienceClientFactory(
    ResilienceProperties properties, ObjectProvider<MeterRegistry> meters) {
    return new ResilienceClientFactory(properties, meters.getIfAvailable());
  }
}
