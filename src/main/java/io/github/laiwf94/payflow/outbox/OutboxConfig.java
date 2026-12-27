package io.github.laiwf94.payflow.outbox;

import io.github.laiwf94.payflow.saga.CrashPoints;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Wires the outbox relays and event replays, and declares the order and operator event topics. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({
  OutboxProperties.class,
  ReplayProperties.class,
  WalRelayProperties.class
})
public class OutboxConfig {

  @Bean
  NewTopic orderEventsTopic(OutboxProperties props) {
    return new NewTopic(props.topic(), props.partitions(), props.replicas());
  }

  @Bean
  NewTopic opsEventsTopic(OutboxProperties props) {
    return new NewTopic(props.opsTopic(), 1, props.replicas());
  }

  /** What counts as sent: marked by the polling relay, or covered by the WAL relay's snapshot. */
  @Bean
  OutboxSent outboxSent(JdbcClient jdbc, WalRelayProperties relay) {
    return new OutboxSent(jdbc, relay.slot());
  }

  @Bean
  OutboxPartitions outboxPartitions(
      JdbcClient jdbc, TransactionTemplate tx, OutboxProperties props, OutboxSent sent) {
    return new OutboxPartitions(jdbc, tx, props, sent);
  }

  @Bean
  OutboxRelay outboxRelay(
      JdbcClient jdbc,
      TransactionTemplate tx,
      KafkaTemplate<String, String> kafka,
      OutboxProperties props,
      WalRelayProperties relay,
      OutboxPartitions partitions,
      OutboxSignal signal,
      Clock clock,
      ObjectProvider<CrashPoints> crash,
      ObjectProvider<RelayListener> listener,
      OutboxSent sent,
      MeterRegistry meters) {
    return new OutboxRelay(
        jdbc,
        tx,
        kafka,
        props,
        partitions,
        signal,
        clock,
        crash.getIfAvailable(() -> CrashPoints.NONE),
        listener.getIfAvailable(() -> RelayListener.NONE),
        sent,
        relay.mode() == WalRelayProperties.Mode.POLLING,
        meters);
  }

  /** Streams the outbox from the write-ahead log when the relay mode is {@code wal}. */
  @Bean
  WalRelay walRelay(
      JdbcConnectionDetails db,
      TransactionTemplate tx,
      KafkaTemplate<String, String> kafka,
      OutboxProperties outbox,
      WalRelayProperties props,
      OutboxRelay polling,
      Clock clock,
      ObjectProvider<CrashPoints> crash,
      ObjectProvider<RelayListener> listener,
      OutboxSent sent,
      MeterRegistry meters) {
    return new WalRelay(
        WalConnections.of(db.getJdbcUrl(), db.getUsername(), db.getPassword()),
        tx,
        kafka,
        outbox,
        props,
        polling::relayOnce,
        clock,
        crash.getIfAvailable(() -> CrashPoints.NONE),
        listener.getIfAvailable(() -> RelayListener.NONE),
        sent,
        meters);
  }

  @Bean
  EventReplayStore eventReplayStore(JdbcClient jdbc, OutboxSent sent) {
    return new EventReplayStore(jdbc, sent);
  }

  @Bean
  EventReplays eventReplays(
      EventReplayStore store, OutboxProperties outbox, ReplayProperties props, Clock clock) {
    return new EventReplays(store, outbox, props, clock);
  }

  @Bean
  EventReplayer eventReplayer(
      EventReplayStore store,
      KafkaTemplate<String, String> kafka,
      KafkaAdmin admin,
      ReplayProperties props,
      OutboxProperties outbox,
      Clock clock,
      ObjectProvider<CrashPoints> crash,
      MeterRegistry meters) {
    return new EventReplayer(
        store,
        kafka,
        ReplayTopics.kafka(admin, outbox),
        props,
        outbox,
        clock,
        crash.getIfAvailable(() -> CrashPoints.NONE),
        meters);
  }
}
