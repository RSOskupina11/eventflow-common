package com.eventflow.etcd.client;

import com.eventflow.etcd.autoconfigure.EtcdProperties;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchResponse;
import io.grpc.netty.GrpcSslContexts;

import java.util.HashMap;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class JetcdSource implements Source {
  private final Client client;
  private final String path;
  private final ByteSequence prefix;

  public JetcdSource(EtcdProperties config) throws Exception {
    path = config.prefix();
    if (path == null || !path.matches("/[^/]+(?:/[^/]+)*/")) {
      throw new IllegalArgumentException("Expected a non-root prefix ending with /");
    }
    prefix = ByteSequence.from(path, UTF_8);
    var builder = Client.builder().endpoints(config.endpoints().toArray(String[]::new));
    if (config.ca() != null) {
      builder.sslContext(GrpcSslContexts.forClient().trustManager(config.ca()).build());
    }
    if (config.username() != null || config.password() != null) {
      if (config.endpoints().stream().anyMatch(url -> !url.startsWith("https://"))) {
        throw new IllegalArgumentException("Credentials require HTTPS");
      }
      builder.user(ByteSequence.from(config.username(), UTF_8))
        .password(ByteSequence.from(config.password(), UTF_8));
    }
    client = builder.build();
  }

  @Override
  public Read read() throws Exception {
    var response = client.getKVClient().get(prefix, GetOption.builder().isPrefix(true).build())
      .orTimeout(5, TimeUnit.SECONDS).get();
    var data = new HashMap<String, String>();
    for (var entry : response.getKvs()) {
      String key = entry.getKey().toString(UTF_8);
      if (!key.startsWith(path)) throw new IllegalStateException("Unexpected etcd range");
      data.put(key.substring(path.length()), entry.getValue().toString(UTF_8));
    }
    return new Read(response.getHeader().getRevision(), data);
  }

  @Override
  public AutoCloseable watch(long revision, Runnable changed, Runnable failed) {
    var options = WatchOption.builder().isPrefix(true).withRevision(revision).build();
    var watcher = client.getWatchClient().watch(prefix, options, new Watch.Listener() {
      public void onNext(WatchResponse response) {
        if (!response.getEvents().isEmpty()) changed.run();
      }

      public void onError(Throwable error) {
        failed.run();
      }

      public void onCompleted() {
        failed.run();
      }
    });
    return watcher::close;
  }

  @Override
  public void close() {
    client.close();
  }
}
