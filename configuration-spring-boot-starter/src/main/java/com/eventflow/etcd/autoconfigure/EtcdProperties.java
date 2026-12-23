package com.eventflow.etcd.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.io.File;
import java.util.List;

@ConfigurationProperties("eventflow.etcd")
public record EtcdProperties(List<String> endpoints, String prefix, String username,
                             String password, File ca, boolean failFast) {
  @java.beans.Transient
  public String password() {
    return password;
  }

  @Override
  public String toString() {
    return "EtcdProperties[prefix=" + prefix + "]";
  }
}
