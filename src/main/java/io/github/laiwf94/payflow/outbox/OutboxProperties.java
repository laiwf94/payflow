package io.github.laiwf94.payflow.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Outbox relay settings ({@code payflow.outbox.*}).
 *
 * @param enabled run the background relay
 * @param topic Kafka topic for order events
 * @param opsTopic Kafka topic for operator events ({@value OutboxWriter#OPS_PREFIX}*), kept apart
 *     from order events so nothing that reads the order stream, merchant-facing or not, sees them
 * @param partitions partitions to create the topic with
 * @param replicas replication factor to create the topic with
 * @param pollInterval idle wait between polls
 * @param batchSize orders (queue heads) claimed per poll
 * @param sendTimeout how long to wait for Kafka to acknowledge a batch; the outbox rows stay locked
 *     meanwhile
 * @param retention how long published events are kept: a day's partition is dropped once its end is
 *     this old and every event in it is published, and rows in the default partition are deleted at
 *     this age, unless an unfinished event replay still covers them. It is also the replay window:
 *     a replay may start up to this long ago, less {@link EventReplays#WINDOW_MARGIN}
 * @param partitionsAhead days after today to keep partitions created for
 * @param partitionLockTimeout how long partition maintenance waits for a table lock before giving
 *     up until its next round; writers queued behind it wait no longer than this
 */
@ConfigurationProperties("payflow.outbox")
public record OutboxProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("payflow.order-events") String topic,
    @DefaultValue("payflow.ops-events") String opsTopic,
    @DefaultValue("6") int partitions,
    @DefaultValue("1") short replicas,
    @DefaultValue("50ms") Duration pollInterval,
    @DefaultValue("100") int batchSize,
    @DefaultValue("10s") Duration sendTimeout,
    @DefaultValue("7d") Duration retention,
    @DefaultValue("3") int partitionsAhead,
    @DefaultValue("200ms") Duration partitionLockTimeout) {

  public OutboxProperties {
    if (topic.equals(opsTopic)) {
      throw new IllegalArgumentException("operator events need a topic of their own");
    }
    if (batchSize < 1 || batchSize > 1000) {
      throw new IllegalArgumentException("outbox batch size must be 1-1000");
    }
    if (partitionsAhead < 1 || partitionsAhead > 60) {
      throw new IllegalArgumentException("outbox partitions ahead must be 1-60 days");
    }
    if (partitionLockTimeout.toMillis() < 1) {
      throw new IllegalArgumentException("outbox partition lock timeout must be at least 1 ms");
    }
  }
}
