package io.github.laiwf94.payflow.outbox;

import io.github.laiwf94.payflow.outbox.EventReplayStore.NewReplay;
import io.github.laiwf94.payflow.outbox.EventReplayStore.Replay;
import io.github.laiwf94.payflow.outbox.EventReplayStore.State;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What an operator can ask of event replays: start one, look at them, and pause, resume or cancel
 * one. The rules a replay must meet are here; {@link EventReplayer} does the sending.
 *
 * <ul>
 *   <li>The range is {@code [from, to)} by event time, with {@code to} no later than now and {@code
 *       from} inside the replay window: {@code payflow.outbox.retention}, where every sent event is
 *       still kept, less {@link #WINDOW_MARGIN}. Partition maintenance drops a day once its end is
 *       a whole retention old by the database's clock; the margin keeps a replay this instance just
 *       accepted clear of such a day even if its clock runs behind the database's.
 *   <li>The topic is a legal Kafka topic name and neither the order topic nor the operator topic: a
 *       replay goes to a topic of its own, so the live stream's consumers never see it twice.
 *   <li>The rate is 1 to {@code payflow.replay.max-rate} events a second.
 * </ul>
 */
public class EventReplays {

  private static final Logger log = LoggerFactory.getLogger(EventReplays.class);

  /** Kafka's own rule for topic names, less the two names it reserves. */
  private static final Pattern TOPIC = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

  public static final int MAX_REASON = 500;

  /** How much of the retention's oldest end a replay can't start in; see the class comment. */
  public static final Duration WINDOW_MARGIN = Duration.ofHours(1);

  /** Why a request was refused. */
  public enum Problem {
    INVALID,
    OUTSIDE_WINDOW,
    NOT_FOUND,
    WRONG_STATE
  }

  /** A replay as it is after the request, or why nothing was written. */
  public sealed interface Outcome {
    record Done(Replay replay) implements Outcome {}

    record Refused(Problem problem, String message) implements Outcome {}
  }

  /** What an operator asks for; {@code rate} and {@code after} may be left out. */
  public record Request(
      String topic,
      Instant from,
      Instant to,
      @Nullable Integer rate,
      @Nullable Long after,
      String operator,
      String reason,
      @Nullable String requestId) {}

  private final EventReplayStore store;
  private final OutboxProperties outbox;
  private final ReplayProperties props;
  private final Clock clock;

  public EventReplays(
      EventReplayStore store, OutboxProperties outbox, ReplayProperties props, Clock clock) {
    this.store = store;
    this.outbox = outbox;
    this.props = props;
    this.clock = clock;
  }

  /** The oldest event time a replay may start at now. */
  public Instant windowStart() {
    return windowStart(now());
  }

  private Instant windowStart(Instant now) {
    return now.minus(outbox.retention()).plus(WINDOW_MARGIN);
  }

  public Outcome create(Request r) {
    Instant now = now();
    String topic = r.topic();
    if (!TOPIC.matcher(topic).matches() || topic.equals(".") || topic.equals("..")) {
      return refused(
          Problem.INVALID, "topic is 1-249 characters of a-z, A-Z, 0-9, '.', '_' and '-'");
    }
    if (topic.equals(outbox.topic()) || topic.equals(outbox.opsTopic())) {
      return refused(
          Problem.INVALID,
          "a replay goes to a topic of its own, not "
              + topic
              + ", so the live stream's consumers don't see its events twice");
    }
    if (!r.from().isBefore(r.to())) {
      return refused(Problem.INVALID, "from must be before to");
    }
    if (r.to().isAfter(now)) {
      return refused(Problem.INVALID, "to can't be in the future; it is " + now + " now");
    }
    Instant windowStart = windowStart(now);
    if (r.from().isBefore(windowStart)) {
      return refused(
          Problem.OUTSIDE_WINDOW,
          "sent events are kept for "
              + outbox.retention()
              + "; the earliest a replay can start at now is "
              + windowStart);
    }
    int rate = r.rate() == null ? props.defaultRate() : r.rate();
    if (rate < 1 || rate > props.maxRate()) {
      return refused(Problem.INVALID, "rate is 1 to " + props.maxRate() + " events a second");
    }
    long after = r.after() == null ? 0 : r.after();
    if (after < 0) {
      return refused(Problem.INVALID, "after is a cursor from an earlier replay, 0 or more");
    }
    String reason = r.reason() == null ? "" : r.reason().strip();
    if (reason.isEmpty() || reason.length() > MAX_REASON) {
      return refused(Problem.INVALID, "reason is required, 1 to " + MAX_REASON + " characters");
    }
    Replay replay =
        store.create(
            new NewReplay(
                topic, r.from(), r.to(), rate, after, r.operator(), reason, r.requestId()),
            now);
    log.info(
        "operator {} started event replay {} of [{}, {}) into {} at {}/s after {}: {}",
        r.operator(),
        replay.id(),
        replay.from(),
        replay.to(),
        topic,
        rate,
        after,
        oneLine(reason));
    return new Outcome.Done(replay);
  }

  public Optional<Replay> find(UUID id) {
    return store.find(id);
  }

  public List<Replay> list(int limit) {
    return store.list(limit);
  }

  /** Stops a running replay where it is; resuming goes on from its cursor. */
  public Outcome pause(UUID id, String operator) {
    return move(id, EnumSet.of(State.RUNNING), State.PAUSED, operator);
  }

  /** Lets a paused replay go on from its cursor. */
  public Outcome resume(UUID id, String operator) {
    return move(id, EnumSet.of(State.PAUSED), State.RUNNING, operator);
  }

  /** Ends a running or paused replay for good; its cursor stays readable for a new one. */
  public Outcome cancel(UUID id, String operator) {
    return move(id, EnumSet.of(State.RUNNING, State.PAUSED), State.CANCELLED, operator);
  }

  private Outcome move(UUID id, Set<State> from, State to, String operator) {
    Optional<Replay> moved = store.transition(id, from, to, operator, now());
    if (moved.isPresent()) {
      log.info("operator {} set event replay {} {}", operator, id, to.code());
      return new Outcome.Done(moved.get());
    }
    Optional<Replay> current = store.find(id);
    if (current.isEmpty()) {
      return refused(Problem.NOT_FOUND, "no event replay " + id);
    }
    return refused(
        Problem.WRONG_STATE,
        "the replay is " + current.get().state().code() + "; it can't be made " + to.code());
  }

  /** To the microsecond, as the database keeps it, so a replay reads the same before and after. */
  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static Outcome refused(Problem p, String message) {
    return new Outcome.Refused(p, message);
  }

  /** A reason on one line, so a log line can't be forged with a newline in it. */
  static String oneLine(String reason) {
    return reason.replaceAll("\\p{Cntrl}", " ");
  }
}
