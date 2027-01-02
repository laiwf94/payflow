package io.github.laiwf94.payflow.ops.web;

import io.github.laiwf94.payflow.api.RequestIds;
import io.github.laiwf94.payflow.ops.OperatorActionLog;
import io.github.laiwf94.payflow.ops.OperatorActions;
import io.github.laiwf94.payflow.ops.OpsProperties;
import io.github.laiwf94.payflow.order.OrderRepository;
import io.github.laiwf94.payflow.outbox.EventReplays;
import io.github.laiwf94.payflow.reconcile.Findings;
import io.github.laiwf94.payflow.reconcile.OpenFindingGauges;
import io.github.laiwf94.payflow.security.ApiKeyStore;
import io.github.laiwf94.payflow.security.ApiKeys;
import io.github.laiwf94.payflow.security.MerchantKeys;
import io.github.laiwf94.payflow.security.ResponseHeaders;
import java.time.Clock;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.autoconfigure.web.ManagementContextConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.ManagementContextType;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import tools.jackson.databind.ObjectMapper;

/**
 * The operator API's beans, in the management server's own context. That context exists only when
 * the management port differs from the public one, which is the default (8081 on 127.0.0.1); if the
 * two are set to the same port there is no operator API at all, rather than one on the public port.
 *
 * <p>Loaded through {@code META-INF/spring/...ManagementContextConfiguration.imports}; the
 * application's component scan leaves this package out (see {@code PayflowApplication}). The
 * simulator process has a management context too but no orders, hence the condition.
 */
@ManagementContextConfiguration(value = ManagementContextType.CHILD, proxyBeanMethods = false)
@ConditionalOnBean(OperatorActions.class)
public class OpsContextConfiguration {

  @Bean
  FilterRegistrationBean<RequestIds> opsRequestIds() {
    FilterRegistrationBean<RequestIds> reg = new FilterRegistrationBean<>(new RequestIds());
    reg.addUrlPatterns("/ops/*");
    reg.setOrder(Ordered.HIGHEST_PRECEDENCE);
    return reg;
  }

  /** The API port's cache, sniffing and framing headers; created keys are answered here. */
  @Bean
  FilterRegistrationBean<ResponseHeaders> opsResponseHeaders() {
    FilterRegistrationBean<ResponseHeaders> reg =
        new FilterRegistrationBean<>(new ResponseHeaders());
    reg.addUrlPatterns("/ops/*");
    reg.setOrder(Ordered.HIGHEST_PRECEDENCE + 5);
    return reg;
  }

  @Bean
  FilterRegistrationBean<OperatorAuthFilter> operatorAuthFilter(
      @Value("${payflow.operator-keys:}") String spec, ObjectMapper json) {
    Optional<ApiKeys> keys =
        spec.isBlank() ? Optional.empty() : Optional.of(ApiKeys.parse(spec, "operator"));
    FilterRegistrationBean<OperatorAuthFilter> reg =
        new FilterRegistrationBean<>(new OperatorAuthFilter(keys, json));
    reg.addUrlPatterns("/ops/*");
    reg.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
    return reg;
  }

  @Bean
  OpsController opsController(
      OperatorActions actions,
      OperatorActionLog audit,
      OrderRepository orders,
      ObjectMapper json,
      Clock clock,
      OpsProperties props) {
    return new OpsController(actions, audit, orders, json, clock, props.stuckAfter());
  }

  @Bean
  OpsApiKeyController opsApiKeyController(
      ApiKeyStore store, MerchantKeys keys, ObjectMapper json, Clock clock) {
    return new OpsApiKeyController(store, keys, json, clock);
  }

  @Bean
  OpsReplayController opsReplayController(EventReplays replays, ObjectMapper json, Clock clock) {
    return new OpsReplayController(replays, json, clock);
  }

  @Bean
  OpsFindingController opsFindingController(
      Findings findings, OpenFindingGauges gauges, ObjectMapper json, Clock clock) {
    return new OpsFindingController(findings, gauges, json, clock);
  }
}
