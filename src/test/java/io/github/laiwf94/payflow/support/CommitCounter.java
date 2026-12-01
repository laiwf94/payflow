package io.github.laiwf94.payflow.support;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.jdbc.datasource.DelegatingDataSource;

/**
 * Counts the transactions the application commits, the way Postgres counts them in {@code
 * pg_stat_database.xact_commit}, but per test and without waiting for the statistics to flush.
 *
 * <p>Registered as a bean in a test's context, it wraps the application's {@link DataSource}. A
 * statement run in autocommit mode is one transaction; statements run with autocommit off are one
 * transaction per {@code commit()} that follows them. A commit with nothing executed before it
 * sends nothing to the server, as the Postgres driver does, so it is not counted. Rollbacks are not
 * commits.
 *
 * <p>Only work done on the thread inside {@link #during} or {@link #record} counts, so background
 * threads (pollers, the in-process simulators' HTTP threads) can't blur the number.
 */
public final class CommitCounter implements BeanPostProcessor {

  /** One committed transaction: the first statement of each one it ran. */
  public record Transaction(List<String> statements) {
    @Override
    public String toString() {
      return String.join(" ; ", statements);
    }
  }

  private static final ThreadLocal<List<Transaction>> recording = new ThreadLocal<>();

  @Override
  public Object postProcessAfterInitialization(Object bean, String name) {
    if (bean instanceof DataSource ds && !(bean instanceof Counting)) {
      return new Counting(ds);
    }
    return bean;
  }

  /** Runs {@code work} on this thread and returns what it committed, in order. */
  public List<Transaction> during(Runnable work) {
    return record(
            () -> {
              work.run();
              return null;
            })
        .transactions();
  }

  /** What {@code work} returned and the transactions it committed. */
  public <T> Recorded<T> record(Supplier<T> work) {
    if (recording.get() != null) {
      throw new IllegalStateException("already recording on this thread");
    }
    List<Transaction> done = new ArrayList<>();
    recording.set(done);
    try {
      T value = work.get();
      return new Recorded<>(value, List.copyOf(done));
    } finally {
      recording.remove();
    }
  }

  /** A value and the transactions committed while computing it. */
  public record Recorded<T>(T value, List<Transaction> transactions) {}

  private void committed(List<String> statements) {
    List<Transaction> done = recording.get();
    if (done != null && !statements.isEmpty()) {
      done.add(new Transaction(List.copyOf(statements)));
    }
  }

  private boolean recordingHere() {
    return recording.get() != null;
  }

  private static String shorten(String sql) {
    String s = sql.strip().replaceAll("\\s+", " ");
    return s.length() <= 80 ? s : s.substring(0, 80);
  }

  private final class Counting extends DelegatingDataSource {
    Counting(DataSource target) {
      super(target);
    }

    @Override
    public Connection getConnection() throws SQLException {
      return wrap(super.getConnection());
    }

    @Override
    public Connection getConnection(String user, String password) throws SQLException {
      return wrap(super.getConnection(user, password));
    }

    private Connection wrap(Connection c) {
      return (Connection)
          Proxy.newProxyInstance(
              CommitCounter.class.getClassLoader(),
              new Class<?>[] {Connection.class},
              new ConnectionHandler(c));
    }
  }

  /** Tracks one connection's open transaction: the statements run since its last commit. */
  private final class ConnectionHandler implements InvocationHandler {
    private final Connection target;
    private final List<String> open = new ArrayList<>();

    ConnectionHandler(Connection target) {
      this.target = target;
    }

    @Override
    public Object invoke(Object proxy, Method m, Object[] args) throws Throwable {
      return switch (m.getName()) {
        case "commit" -> {
          Object r = call(m, args);
          committed(open);
          open.clear();
          yield r;
        }
        case "rollback" -> {
          Object r = call(m, args);
          if (args == null || args.length == 0) {
            open.clear();
          }
          yield r;
        }
        case "setAutoCommit" -> {
          boolean wasOff = !target.getAutoCommit();
          Object r = call(m, args);
          if (wasOff && (Boolean) args[0]) {
            // Turning autocommit back on commits the open transaction (JDBC 4, Connection).
            committed(open);
            open.clear();
          }
          yield r;
        }
        case "createStatement", "prepareStatement", "prepareCall" -> {
          Object s = call(m, args);
          String sql = args != null && args.length > 0 && args[0] instanceof String q ? q : null;
          Class<?> type =
              s instanceof CallableStatement
                  ? CallableStatement.class
                  : s instanceof PreparedStatement ? PreparedStatement.class : Statement.class;
          yield Proxy.newProxyInstance(
              CommitCounter.class.getClassLoader(),
              new Class<?>[] {type},
              new StatementHandler(this, (Statement) s, sql));
        }
        default -> call(m, args);
      };
    }

    void executed(String sql) throws SQLException {
      if (!recordingHere()) {
        return;
      }
      if (target.getAutoCommit()) {
        committed(List.of(shorten(sql)));
      } else {
        open.add(shorten(sql));
      }
    }

    private Object call(Method m, Object[] args) throws Throwable {
      try {
        return m.invoke(target, args);
      } catch (InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  private static final class StatementHandler implements InvocationHandler {
    private final ConnectionHandler connection;
    private final Statement target;
    private final String preparedSql;

    StatementHandler(ConnectionHandler connection, Statement target, String preparedSql) {
      this.connection = connection;
      this.target = target;
      this.preparedSql = preparedSql;
    }

    @Override
    public Object invoke(Object proxy, Method m, Object[] args) throws Throwable {
      Object r;
      try {
        r = m.invoke(target, args);
      } catch (InvocationTargetException e) {
        throw e.getCause();
      }
      if (m.getName().toLowerCase(Locale.ROOT).startsWith("execute")) {
        String sql =
            args != null && args.length > 0 && args[0] instanceof String q ? q : preparedSql;
        connection.executed(sql == null ? "?" : sql);
      }
      return r;
    }
  }
}
