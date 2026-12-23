package com.eventflow.etcd;

import com.eventflow.etcd.autoconfigure.EtcdProperties;
import com.eventflow.etcd.client.ConfigMonitor;
import com.eventflow.etcd.client.JetcdSource;
import com.eventflow.etcd.config.ConfigurationProvider;
import com.eventflow.etcd.config.DynamicProperty;
import com.eventflow.etcd.config.DynamicSchema;
import org.springframework.mock.env.MockEnvironment;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

class EtcdContainerTest {
  @Test
  void watchesOnlyConfiguredPrefix() throws Exception {
    try (var container = new GenericContainer<>("gcr.io/etcd-development/etcd:v3.6.5")
      .withExposedPorts(2379)
      .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("/usr/local/bin/etcd"))
      .withCommand("--data-dir=/tmp/data", "--listen-client-urls=http://0.0.0.0:2379",
        "--advertise-client-urls=http://localhost:2379")) {
      container.start();
      String endpoint = "http://" + container.getHost() + ":" + container.getMappedPort(2379);
      var props = new EtcdProperties(List.of(endpoint), "/demo/a/", null, null, null, true);
      var key = new DynamicProperty<>("key", String.class, text -> text);
      var foreign = new DynamicProperty<>("foreign", String.class, text -> text);
      var settings = new ConfigurationProvider(
        new MockEnvironment().withProperty("key", "local").withProperty("foreign", "local"),
        DynamicSchema.of(key, foreign));
      try (var writer = Client.builder().endpoints(endpoint).build()) {
        put(writer, "/demo/a/key", "initial");
        put(writer, "/demo/ab/foreign", "ignore");
        try (var monitor = new ConfigMonitor(new JetcdSource(props), settings, true)) {
          assertEquals("initial", settings.getDynamic(key));
          assertEquals("local", settings.getDynamic(foreign));
          assertEquals("local", settings.getProperty("key", String.class));
          put(writer, "/demo/b/key", "ignore");
          put(writer, "/demo/a/key", "next");
          await().until(() -> settings.getDynamic(key).equals("next"));
          assertEquals("local", settings.getProperty("key", String.class));
        }
      }
    }
  }

  private void put(Client client, String key, String value) throws Exception {
    client.getKVClient().put(ByteSequence.from(key, UTF_8), ByteSequence.from(value, UTF_8))
      .get(10, TimeUnit.SECONDS);
  }
}
