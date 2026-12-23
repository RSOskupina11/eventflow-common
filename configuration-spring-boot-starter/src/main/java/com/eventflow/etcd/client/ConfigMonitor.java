package com.eventflow.etcd.client;

import com.eventflow.etcd.config.ConfigurationProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;

public final class ConfigMonitor implements AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(ConfigMonitor.class);
  private final Source source;
  private final ConfigurationProvider provider;
  private final Thread worker = Thread.ofPlatform().daemon().name("etcd-config").unstarted(this::run);
  private volatile String state = "starting";
  private volatile boolean stopped;
  private AutoCloseable watcher;
  private ArrayBlockingQueue<Boolean> signals;
  private long delay = 1000;

  public ConfigMonitor(Source source, ConfigurationProvider provider, boolean failFast) {
    this.source = source;
    this.provider = provider;
    try {
      refresh();
    } catch (Exception ex) {
      degraded(ex);
      if (failFast) {
        close();
        throw new IllegalStateException("Initial etcd configuration unavailable or invalid");
      }
    }
    worker.start();
  }

  public String state() {
    return state;
  }

  private void refresh() throws Exception {
    closeWatch();
    var result = source.read();
    provider.update(result.data());
    // Each watch owns its queue so late callbacks cannot invalidate its successor.
    var queue = new ArrayBlockingQueue<Boolean>(1);
    signals = queue;
    watcher = source.watch(result.revision() + 1, () -> queue.offer(true), () -> queue.offer(false));
    state = "connected";
    log.debug("Loaded etcd revision {}", result.revision());
  }

  private void run() {
    while (!stopped) {
      try {
        if (watcher == null) {
          backoff();
        } else {
          // A periodic range read also recovers silently stalled watches.
          Boolean changed = signals.poll(30, TimeUnit.SECONDS);
          if (Boolean.FALSE.equals(changed)) {
            state = "disconnected";
            log.warn("etcd watch ended, resynchronizing");
            backoff();
          } else {
            delay = 1000;
          }
        }
        if (!stopped) refresh();
      } catch (InterruptedException ex) {
        return;
      } catch (Exception ex) {
        degraded(ex);
      }
    }
  }

  private void backoff() throws InterruptedException {
    Thread.sleep(delay);
    delay = Math.min(30000, delay * 2);
  }

  private void degraded(Exception ex) {
    state = "degraded";
    log.warn("etcd refresh failed ({}), retaining cached settings", ex.getClass().getSimpleName());
  }

  private void closeWatch() {
    var previous = watcher;
    watcher = null;
    if (previous != null) {
      try {
        previous.close();
      } catch (Exception ex) {
        log.warn("Failed to close etcd watch");
      }
    }
  }

  @Override
  public void close() {
    stopped = true;
    worker.interrupt();
    try {
      worker.join();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    }
    closeWatch();
    source.close();
  }
}
