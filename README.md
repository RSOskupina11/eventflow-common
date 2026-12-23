# EventFlow Common

Java 21 and Spring Boot 4.1.3. The root `com.eventflow:eventflow-common:0.1.0`
is the Maven parent and reactor aggregator. Each module builds an ordinary library
JAR. There is no dependency between modules.

| Module | Purpose | Current consumers |
| --- | --- | --- |
| configuration-spring-boot-starter | Spring settings and optional jetcd 0.8.7 monitoring | User, Event, Guest |
| resilience-spring-boot-starter | Named Resilience4j executors, HTTP timeouts and Micrometer | Guest |

## Consumer POM

Keep only the dependencies the service needs. Consumers can retain their own
Spring Boot parent. Maven needs registry access to the common parent POM too.

```xml
<repositories>
  <repository>
    <id>github</id>
    <url>https://maven.pkg.github.com/rsoskupina11/eventflow-common</url>
  </repository>
</repositories>
<dependencies>
  <dependency>
    <groupId>com.eventflow</groupId>
    <artifactId>configuration-spring-boot-starter</artifactId>
    <version>0.1.0</version>
  </dependency>
  <dependency>
    <groupId>com.eventflow</groupId>
    <artifactId>resilience-spring-boot-starter</artifactId>
    <version>0.1.0</version>
  </dependency>
</dependencies>
```

## Publish and consume

From the common root, run `bash mvnw -B -pl resilience-spring-boot-starter test`
for just the resilience tests. Docker is needed for the full configuration tests.
Pushes to dev and main validate both modules. After local verification and review,
publish manually from main.
Keep the root version and both child parent references aligned. Update consumer
versions for each new release. The workflow uses GITHUB_TOKEN with packages write
permission and checks all three POMs and both JARs before deploying the whole
reactor. An existing complete release is skipped. A partial release blocks publication.
Maven deployAtEnd defers uploads until all modules build, but registry uploads are
not atomic. Investigate partial publication and use a new version if necessary.

```bash
bash mvnw -B clean verify
bash mvnw -B install
gh workflow run ci-cd.yaml --ref main -f version=0.1.0
gh run list --workflow ci-cd.yaml
```

Grant consuming repositories Actions read access to the common parent package
and each consumed starter where supported.
For cross-repository access otherwise set PACKAGES_READ_TOKEN to a classic PAT
with read:packages for an account with package access and PACKAGES_USER to its login
as an Actions variable. For local Maven use the github server in ~/.m2/settings.xml
or the consumers' .mvn/github.xml with PACKAGES_USER and PACKAGES_TOKEN from
your secret manager. The consumers pass these through BuildKit secret mounts.

## Configuration starter

```yaml
eventflow:
  etcd:
    enabled: true
    endpoints: [https://etcd.eventflow-config.svc.cluster.local:2379]
    prefix: /eventflow/dev/example/
    ca: /run/etcd/ca.crt
    fail-fast: true
```

Supply EVENTFLOW_ETCD_USERNAME and EVENTFLOW_ETCD_PASSWORD together via Secret
references. Credentials require HTTPS. Omit ca to use system trust. Use an isolated
read-only account for each service and environment.

## Service settings

Extend ServiceSettings in each service and inject that component into consumers.
Each getter explicitly selects its source.

- `getProperty(key, type)` always uses Spring Environment, including its normal
  property source precedence, placeholder resolution and typed conversion. Use
  this for static settings and secrets supplied through Kubernetes environment
  variables. A missing required property fails even if etcd contains that key.
- `getDynamic(descriptor)` reads one declared value from the validated local
  snapshot. The zero-argument overload captures the entire dynamic revision
  for related reads. Undeclared dynamic keys fail even when Spring has a value.

Neither getter contacts etcd. The provider never adds etcd as a Spring property source. Boot still configures the
datasource, HTTP server and etcd client. Keep credentials in external Secrets.
Keep settings beans out of controllers' response types and logs.

Declare one static DynamicSchema bean per service. A static factory lets Spring
construct the schema before the provider and the service settings instance.
The empty schema allows only Spring lookups. Each descriptor defines one exact
key, its type and its validation once. Put defaults in application.yaml.

```yaml
example:
  label: local
  enabled: true
  limit: 20
  password: ${EXAMPLE_PASSWORD}
```

```java
import com.eventflow.etcd.config.*;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

@Component
class ExampleSettings extends ServiceSettings {
    private static final DynamicProperty<Boolean> ENABLED = DynamicProperty.flag("example.enabled");
    private static final DynamicProperty<Integer> LIMIT = DynamicProperty.integer("example.limit", 1, 100);

    ExampleSettings(ConfigurationProvider provider) {
        super(provider);
    }

    @Bean
    static DynamicSchema dynamicSchema() {
        return DynamicSchema.of(ENABLED, LIMIT);
    }

    String label() { return getProperty("example.label", String.class); }
    String password() { return getProperty("example.password", String.class); }
    int localLimit() { return getProperty("example.limit", Integer.class); }
    int limit() { return getDynamic(LIMIT); }
    boolean isEnabled() { return getDynamic(ENABLED); }

    record Limits(boolean enabled, int limit) {}

    Limits snapshot() {
        var current = getDynamic();
        return new Limits(current.get(ENABLED), current.get(LIMIT));
    }
}
```

With Spring's example.limit set to 20 and an etcd update of 35, localLimit()
returns 20 and limit() returns 35. Startup captures and validates Spring defaults
only for the declared dynamic keys. Disabled integration uses this initial snapshot.
Deleting a key restores its captured default without another Spring lookup.

Call exampleSettings.snapshot() once per operation to keep enabled and limit
on the same revision. Keep secrets out of the dynamic schema. Undeclared entries
in an etcd response are ignored.
Use longNumber for long bounds or supply a parser returning an immutable object.
Local defaults must be present and valid even with etcd disabled. Only true and
false are accepted as flags, ignoring case. Every full prefix read starts from
the validated defaults, so a deleted key reverts to its local value. A malformed
declared value rejects the entire candidate. Static values and credentials stay
outside the snapshot. No getter contacts etcd.

For a focused local run without Docker, use
`bash mvnw -B -pl configuration-spring-boot-starter -Dtest=ConfigurationProviderTest,ConfigMonitorTest test`.
The full verify command above also runs EtcdContainerTest with Docker.
Use the local install before building consumers against unpublished changes.

A single worker replaces the
volatile snapshot after validation. The watch starts at the linearizable range
revision plus one. Events trigger a new full read, coalescing rapid changes.
Watch failure, completion or compaction starts a fresh range/watch cycle with
1 to 30 second exponential backoff. A 30 second periodic resync handles silent
stalls. Each range request times out after five seconds. Shutdown interrupts the
worker and closes the watcher and client.

Startup defaults to cached local values on connection failure unless fail-fast is
enabled. Invalid bootstrap settings such as a bad CA path fail client construction.
Runtime failures keep the last valid in-memory snapshot. When Boot health support
is present the etcdConfig contributor reports UP or DEGRADED. Leave it out of
liveness. See the infrastructure README for deployment, recovery and outage tests.

## Resilience starter

The auto-configuration registers a ResilienceClientFactory. Inject it into a
Spring component and register one client per downstream dependency at construction.
The factory owns three shared registries. It binds their metrics once if a
MeterRegistry is available. Each name gets a separate breaker, retry and bulkhead.
Use a stable client name and reuse the same Policy instance across registrations.
A different policy for an existing name or a conflicting metric alias is rejected.

### Configuration

ResilienceProperties holds the built-in values in Java. Spring binds optional
fields and validates the merged immutable settings at startup, including configured
clients that have not yet been requested. Omitted fields inherit from the next
lower level. Explicit zeroes are preserved where permitted. Named client values
take priority over application defaults, which take priority over built-in defaults.
These settings are static and independent of etcd.

| Property | Built-in value |
| --- | ---: |
| `connect-timeout-ms` | 1000 |
| `read-timeout-ms` | 2000 |
| `circuit-breaker-sliding-window-size` | 20 |
| `circuit-breaker-minimum-calls` | 10 |
| `circuit-breaker-failure-rate-threshold` | 50 |
| `circuit-breaker-slow-call-duration-ms` | 1500 |
| `circuit-breaker-slow-call-rate-threshold` | 50 |
| `circuit-breaker-wait-duration-open-ms` | 30000 |
| `circuit-breaker-permitted-half-open-calls` | 5 |
| `retry-max-attempts` | 3 |
| `retry-initial-interval-ms` | 200 |
| `retry-multiplier` | 2.0 |
| `retry-randomization-factor` | 0.5 |
| `bulkhead-max-concurrent-calls` | 25 |
| `bulkhead-max-wait-ms` | 0 |

```yaml
eventflow:
  resilience:
    defaults:
      retry-max-attempts: 2
    clients:
      inventory:
        read-timeout-ms: 3000
      catalog:
        bulkhead-max-concurrent-calls: 15
```

Here both clients allow two attempts for retry-enabled calls. Inventory inherits
25 bulkhead permits and catalog inherits the 2000 ms read timeout. Use the same
exact names in Java as in YAML.

### Adding a client

Add the resilience dependency and your normal HTTP message converters. Configure
the destination and credentials in the consuming service. For example, an
idempotent lookup can retry transport errors and HTTP 503 responses. This example
excludes HTTP 404 from breaker accounting. Adjust both predicates for your API.

```java
import com.eventflow.resilience.ResilienceClientFactory;
import com.eventflow.resilience.ResilientExecutor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

@Component
class InventoryClient {
    private static final ResilienceClientFactory.Policy POLICY = new ResilienceClientFactory.Policy(
            error -> error instanceof ResourceAccessException
                    || error instanceof HttpServerErrorException.ServiceUnavailable,
            error -> error instanceof HttpClientErrorException.NotFound);

    private final ResilientExecutor executor;
    private final RestClient http;

    InventoryClient(ResilienceClientFactory factory, @Value("${inventory.url}") String url) {
        executor = factory.client("inventory", POLICY);
        http = executor.httpClient().baseUrl(url).build();
    }

    String lookup(String id) {
        return executor.executeWithRetry(() ->
                http.get().uri("/items/{id}", id).retrieve().body(String.class));
    }
}
```

Services using ServiceSettings can supply the URL through their static getter.
For a write or any operation unsafe to repeat, use `executor.execute(operation)`.
It makes one guarded attempt. The HTTP builder applies connect and read timeouts.
Call through the executor to apply the other guards.

`executeWithRetry` wraps the circuit breaker, which wraps the bulkhead. Backoff
with jitter occurs between attempts after releasing the permit. Each attempt counts
toward the breaker unless the ignore predicate excludes the exception. The two
predicates are independent. Open-circuit and bulkhead rejection exceptions never
trigger retries. The caller maps outcomes and supplies any fallback. Guest uses
`factory.client("event-service", "eventService", OWNERSHIP)` to retain its old
Micrometer label. The common library has no knowledge of the ownership endpoint.
