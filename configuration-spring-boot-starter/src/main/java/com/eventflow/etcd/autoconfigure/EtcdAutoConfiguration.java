package com.eventflow.etcd.autoconfigure;

import com.eventflow.etcd.client.ConfigMonitor;
import com.eventflow.etcd.client.JetcdSource;
import com.eventflow.etcd.config.ConfigurationProvider;
import com.eventflow.etcd.config.DynamicSchema;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@AutoConfiguration
public class EtcdAutoConfiguration {
  @Bean
  @ConditionalOnMissingBean
  ConfigurationProvider configurationProvider(Environment environment, ObjectProvider<DynamicSchema> schema) {
    return new ConfigurationProvider(environment, schema.getIfAvailable(() -> DynamicSchema.of()));
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnProperty(prefix = "eventflow.etcd", name = "enabled", havingValue = "true")
  @EnableConfigurationProperties(EtcdProperties.class)
  static class Connection {
    @Bean
    ConfigMonitor etcdMonitor(EtcdProperties properties, ConfigurationProvider provider) throws Exception {
      return new ConfigMonitor(new JetcdSource(properties), provider, properties.failFast());
    }
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnProperty(prefix = "eventflow.etcd", name = "enabled", havingValue = "true")
  @ConditionalOnClass(HealthIndicator.class)
  static class Actuator {
    @Bean
    HealthIndicator etcdConfigHealthIndicator(ConfigMonitor monitor) {
      return () -> {
        String state = monitor.state();
        return Health.status("connected".equals(state) ? "UP" : "DEGRADED")
          .withDetail("configuration", state).build();
      };
    }
  }
}
