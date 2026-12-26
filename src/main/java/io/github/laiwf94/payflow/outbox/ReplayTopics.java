package io.github.laiwf94.payflow.outbox;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.springframework.kafka.core.KafkaAdmin;

/** Makes sure a replay's topic exists before the first record goes to it. */
@FunctionalInterface
public interface ReplayTopics {

  /** Creates {@code topic} if it doesn't exist; an existing topic is left exactly as it is. */
  void ensure(String topic);

  /**
   * Creates missing topics with the order topic's partitions and replicas, so a replay spreads its
   * orders the way the live stream does. An existing topic is never modified: adding partitions to
   * it would move keys between partitions under its consumers.
   */
  static ReplayTopics kafka(KafkaAdmin admin, OutboxProperties props) {
    return topic -> {
      try (AdminClient client = AdminClient.create(admin.getConfigurationProperties())) {
        client
            .createTopics(List.of(new NewTopic(topic, props.partitions(), props.replicas())))
            .all()
            .get(props.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
      } catch (ExecutionException e) {
        if (!(e.getCause() instanceof TopicExistsException)) {
          throw new IllegalStateException("can't create replay topic " + topic, e.getCause());
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted creating replay topic " + topic, e);
      } catch (TimeoutException e) {
        throw new IllegalStateException(
            "Kafka did not create replay topic " + topic + " in time", e);
      }
    };
  }
}
