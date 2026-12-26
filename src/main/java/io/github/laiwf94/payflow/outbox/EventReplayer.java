package io.github.laiwf94.payflow.outbox;

import io.github.laiwf94.payflow.observability.TraceContext;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Claimed;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Event;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Replay;
import io.github.laiwf94.payflow.outbox.EventReplayStore.State;
import io.github.laiwf94.payflow.saga.CrashPoints;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Sends the events of running replays again, into each replay's own topic, at no more than its
 * rate.
 *
 * <p>A replay is worked by one replayer at a time, under a lease renewed with every batch. A batch
 * is the next events after the replay's cursor, in outbox id order, keyed by order id like the live
 * stream, so each order's events reach a consumer in the order they happened. Once Kafka has
 * acknowledged every event of a batch the cursor moves past it; if the replayer dies first, the
 * replayer that takes over sends that batch again. Like the live stream, a replay is at least once:
 * consumers deduplicate by the {@code event-id} header. Each record also carries {@code replay-id}.
 *
 * <p>A replay never overtakes the relay: it stops in front of the first event in its range that
 * hasn't been published yet and waits for it. It doesn't read its range at all until {@link
 * ReplayProperties#settle()} after the range's end, so every transaction that wrote an event dated
 * inside the range has committed and nothing with a lower id can appear behind the cursor.
 *
 * <p>The pace is kept per batch: a batch of {@code n} events takes at least {@code n / rate}
 * seconds, sending and waiting included, so a replay can't outrun its rate over any stretch longer
 * than one batch (about a tenth of a second's worth).
 */
public class EventReplayer implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(EventReplayer.class);

  /** The header naming the replay a record was sent by. */
  public static final String HEADER_REPLAY_ID = "replay-id";

  /** What one batch came to. */
  public sealed interface Step {
    /** {@code count} events were sent and the cursor moved past them. */
    record Sent(int count) implements Step {}

    /** Nothing to send yet: the range hasn't settled, or its next event isn't published. */
    record Waiting(String why) implements Step {}

    /** Every event in the range was sent; the replay is completed. */
    record Completed() implements Step {}

    /** The replay is no longer this replayer's to work: paused, cancelled or taken over. */
    record Stopped(String why) implements Step {}
  }

  private final EventReplayStore store;
  private final KafkaTemplate<String, String> kafka;
  private final ReplayTopics topics;
  private final ReplayProperties props;
  private final OutboxProperties outbox;
  private final Clock clock;
  private final CrashPoints crash;
  private final Counter replayed;
  private final Set<String> topicsReady = ConcurrentHashMap.newKeySet();

  /** The cursor of each claim this replayer holds, as far as it has moved it. */
  private final ConcurrentHashMap<UUID, Long> positions = new ConcurrentHashMap<>();

  private final Object wake = new Object();
  private volatile boolean running;
  private Thread thread;

  public EventReplayer(
      EventReplayStore store,
      KafkaTemplate<String, String> kafka,
      ReplayTopics topics,
      ReplayProperties props,
      OutboxProperties outbox,
      Clock clock,
      CrashPoints crash,
      MeterRegistry meters) {
    this.store = store;
    this.kafka = kafka;
    this.topics = topics;
    this.props = props;
    this.outbox = outbox;
    this.clock = clock;
    this.crash = crash;
    this.replayed =
        Counter.builder("payflow.outbox.replayed")
            .description("events sent again by operator replays")
            .register(meters);
  }

  /** Claims a running replay no one holds, if there is one. */
  public Optional<Claimed> claim() {
    return store.claim(clock.instant(), props.lease());
  }

  /**
   * Sends the next batch of a claimed replay and moves its cursor past it. Doesn't wait for the
   * pace: the caller does, from the returned count.
   */
  public Step step(Claimed claimed) {
    Replay r = claimed.replay();
    Instant now = clock.instant();
    // Checked before anything is sent, so a replayer whose lease was taken over, or whose replay
    // was paused or cancelled, sends nothing more.
    Optional<State> state = store.renew(r.id(), claimed.token(), now, props.lease());
    if (state.isEmpty()) {
      return new Step.Stopped(
          "the lease is gone: another replayer took over, or the replay was cancelled");
    }
    if (state.get() != State.RUNNING) {
      store.release(r.id(), claimed.token());
      return new Step.Stopped("the replay is " + state.get().code());
    }
    if (now.isBefore(r.to().plus(props.settle()))) {
      return new Step.Waiting("the range ends at " + r.to());
    }
    long cursor = cursor(claimed);
    List<Event> events = store.events(r, cursor, ReplayProperties.batchSize(r.rate()));
    List<Event> sendable = new ArrayList<>(events.size());
    for (Event e : events) {
      if (!e.sent()) {
        break;
      }
      sendable.add(e);
    }
    if (events.isEmpty()) {
      if (store.complete(r.id(), claimed.token(), now)) {
        log.info("event replay {} into {} completed", r.id(), r.topic());
        return new Step.Completed();
      }
      return new Step.Stopped("the replay changed before it could complete");
    }
    if (sendable.isEmpty()) {
      return new Step.Waiting("event " + events.getFirst().id() + " isn't sent yet");
    }
    ensureTopic(r.topic());
    send(r, sendable);
    crash.at("replay:sent");
    long last = sendable.getLast().id();
    Optional<State> after =
        store.advance(
            r.id(), claimed.token(), last, sendable.size(), clock.instant(), props.lease());
    if (after.isEmpty()) {
      return new Step.Stopped(
          "the lease is gone: another replayer took over, or the replay was cancelled");
    }
    positions.put(claimed.token(), last);
    replayed.increment(sendable.size());
    if (after.get() != State.RUNNING) {
      store.release(r.id(), claimed.token());
      return new Step.Stopped("the replay is " + after.get().code());
    }
    return new Step.Sent(sendable.size());
  }

  private long cursor(Claimed claimed) {
    return positions.getOrDefault(claimed.token(), claimed.replay().cursor());
  }

  private void send(Replay r, List<Event> events) {
    List<CompletableFuture<?>> sends = new ArrayList<>(events.size());
    byte[] replayId = bytes(r.id().toString());
    for (Event e : events) {
      ProducerRecord<String, String> record =
          new ProducerRecord<>(r.topic(), e.aggregateId().toString(), e.payload());
      record.headers().add(OutboxRelay.HEADER_EVENT_ID, bytes(e.eventId().toString()));
      record.headers().add(OutboxRelay.HEADER_EVENT_TYPE, bytes(e.type()));
      record.headers().add(OutboxRelay.HEADER_CORRELATION_ID, bytes(e.correlationId()));
      if (e.traceparent() != null) {
        record.headers().add(TraceContext.HEADER, bytes(e.traceparent()));
      }
      record.headers().add(HEADER_REPLAY_ID, replayId);
      sends.add(kafka.send(record));
    }
    try {
      CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
          .get(outbox.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while replaying", e);
    } catch (ExecutionException | TimeoutException e) {
      throw new IllegalStateException("Kafka did not acknowledge the replay batch", e);
    }
  }

  private void ensureTopic(String topic) {
    if (!topicsReady.contains(topic)) {
      topics.ensure(topic);
      topicsReady.add(topic);
    }
  }

  /**
   * Works {@code claimed} until it completes, stops or this replayer is stopped, keeping its pace.
   * Returns the last step.
   */
  Step work(Claimed claimed) throws InterruptedException {
    Replay r = claimed.replay();
    log.info(
        "event replay {} into {} from cursor {} at {}/s", r.id(), r.topic(), r.cursor(), r.rate());
    try {
      while (true) {
        long started = System.nanoTime();
        Step s = step(claimed);
        switch (s) {
          case Step.Sent sent -> {
            long due = started + TimeUnit.SECONDS.toNanos(sent.count()) / r.rate();
            pause(Duration.ofNanos(due - System.nanoTime()));
          }
          case Step.Waiting w -> pause(props.pollInterval());
          case Step.Completed c -> {
            return s;
          }
          case Step.Stopped st -> {
            log.info("event replay {} stopped here: {}", r.id(), st.why());
            return s;
          }
        }
        if (!running) {
          // Handed back at once, so another instance goes on from the cursor without waiting for
          // the lease to run out.
          store.release(r.id(), claimed.token());
          return new Step.Stopped("this instance is stopping");
        }
      }
    } finally {
      positions.remove(claimed.token());
    }
  }

  private void pause(Duration d) throws InterruptedException {
    if (d.isNegative() || d.isZero()) {
      return;
    }
    synchronized (wake) {
      if (running) {
        TimeUnit.NANOSECONDS.timedWait(wake, d.toNanos());
      }
    }
  }

  private void loop() {
    while (running) {
      try {
        Optional<Claimed> claimed = claim();
        if (claimed.isPresent()) {
          work(claimed.get());
        } else {
          pause(props.pollInterval());
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      } catch (RuntimeException e) {
        // Kafka or Postgres is unavailable. The replay keeps its cursor; its lease runs out and it
        // is claimed again, here or on another instance.
        log.warn("event replay failed, will retry: {}", e.getMessage());
        try {
          pause(props.pollInterval().multipliedBy(5));
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public void start() {
    if (!props.enabled() || running) {
      return;
    }
    running = true;
    thread = Thread.ofPlatform().daemon().name("event-replayer").start(this::loop);
  }

  @Override
  public void stop() {
    running = false;
    synchronized (wake) {
      wake.notifyAll();
    }
    if (thread != null) {
      try {
        thread.join(outbox.sendTimeout().toMillis() + 1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isRunning() {
    return running;
  }
}
