package com.cancache.agent.service;
import com.cancache.agent.config.AgentConfig;
import com.cancache.agent.config.AgentConfigValidator;
import com.cancache.agent.model.UpstreamState;
import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.vertx.core.Vertx;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
public class LeaseRepro {
  public static void main(String[] args) throws Exception {
    var config = new SmallRyeConfigBuilder().withMapping(AgentConfig.class)
        .withConverter(Duration.class, 100, new DurationConverter())
        .withDefaultValue("agent.discovery.dns", "cache.internal")
        .withDefaultValue("agent.registration.ttl", "100ms")
        .build().getConfigMapping(AgentConfig.class);
    var validator = new AgentConfigValidator();
    var field = AgentConfigValidator.class.getDeclaredField("config"); field.setAccessible(true); field.set(validator, config);
    var validate = AgentConfigValidator.class.getDeclaredMethod("validate"); validate.setAccessible(true); validate.invoke(validator);
    System.out.println("validatorAcceptedTTLms=" + config.registration().ttl().toMillis());
    // Only the test listener port differs, allowing the OS to allocate an isolated port.
    var registration = (AgentConfig.Registration) Proxy.newProxyInstance(AgentConfig.class.getClassLoader(),
        new Class<?>[]{AgentConfig.Registration.class}, (p,m,a) -> m.getName().equals("port") ? 0 : m.invoke(config.registration(), a));
    var testConfig = (AgentConfig) Proxy.newProxyInstance(AgentConfig.class.getClassLoader(),
        new Class<?>[]{AgentConfig.class}, (p,m,a) -> m.getName().equals("registration") ? registration : m.invoke(config, a));
    AtomicLong now = new AtomicLong(0);
    var registry = new UpstreamRegistry(now::get);
    var service = new RegistrationService();
    var vertx = Vertx.vertx();
    service.vertx=vertx; service.config=testConfig; service.registry=registry;
    service.metrics=new MetricsModel(); service.healthService=new HealthService();
    try {
      service.start();
      try (var socket = new Socket("127.0.0.1", service.actualPort())) {
        socket.setSoTimeout(2000);
        socket.getOutputStream().write("REGISTER cache-node 11212\n".getBytes(StandardCharsets.US_ASCII));
        System.out.println("ACK=" + new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII)).readLine());
      }
      var node = registry.all().getFirst(); node.state(UpstreamState.UP); now.set(500);
      System.out.println("requestedTTLms=100 actualTTLms=" + node.registrationExpiresAt().toEpochMilli() + " readyAfter500ms=" + registry.upCount());
    } finally {service.stop(); vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);}
  }
}
