package com.eventflow.etcd.client;

import java.util.Map;

public interface Source extends AutoCloseable {
  Read read() throws Exception;

  AutoCloseable watch(long revision, Runnable changed, Runnable failed);

  @Override
  void close();

  record Read(long revision, Map<String, String> data) {
    @Override
    public String toString() {
      return "Read[revision=" + revision + "]";
    }
  }
}
