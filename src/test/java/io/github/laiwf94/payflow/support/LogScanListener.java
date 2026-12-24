package io.github.laiwf94.payflow.support;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;

/**
 * Runs the whole suite's log output through {@link LogScan}: every line the test JVM writes to
 * standard output or error (Logback's console appender, which Spring Boot configures, writes there,
 * structured or plain), from the first test to the last, and at the end every {@code build/*.log}
 * written meanwhile, which is where the tests that start payflow as a child process send its
 * output. Registered with the JUnit Platform launcher through {@code META-INF/services}, so every
 * engine's tests (Jupiter and jqwik) run under it.
 *
 * <p>When the test plan finishes it writes {@code build/log-scan/<pid>.txt}: how much it read and
 * every leak, masked, with the test that was running. The Gradle test task fails if a report lists
 * a leak, or if there is no report at all.
 */
public final class LogScanListener implements TestExecutionListener {

  /** Where reports go; the test task reads them. */
  static final Path REPORTS = Path.of("build", "log-scan");

  private static final AtomicLong LINES = new AtomicLong();
  private static final AtomicLong BYTES = new AtomicLong();
  private static ScanningStream out;
  private static ScanningStream err;
  private static Instant started;

  @Override
  public void testPlanExecutionStarted(TestPlan testPlan) {
    install();
  }

  @Override
  public void executionStarted(TestIdentifier id) {
    if (id.isTest()) {
      LogScan.running(id.getLegacyReportingName() + " (" + id.getUniqueId() + ")");
    }
  }

  @Override
  public void executionFinished(TestIdentifier id, TestExecutionResult result) {
    if (id.isTest()) {
      LogScan.running("(between tests, after " + id.getLegacyReportingName() + ")");
    }
  }

  @Override
  public void testPlanExecutionFinished(TestPlan testPlan) {
    LogScan.running("(after the last test)");
    List<Path> children = scanChildLogs();
    synchronized (LogScanListener.class) {
      if (out != null) {
        out.finish();
        err.finish();
      }
    }
    write(children);
  }

  /** Tees standard output and error through the scan, once per JVM. */
  static synchronized void install() {
    if (out != null) {
      return;
    }
    started = Instant.now();
    out = new ScanningStream(System.out, "stdout");
    err = new ScanningStream(System.err, "stderr");
    System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
    System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
  }

  private static List<Path> scanChildLogs() {
    List<Path> scanned = new ArrayList<>();
    Path build = Path.of("build");
    if (started == null || !Files.isDirectory(build)) {
      return scanned;
    }
    FileTime since = FileTime.from(started);
    try (DirectoryStream<Path> logs = Files.newDirectoryStream(build, "*.log")) {
      for (Path log : logs) {
        if (Files.getLastModifiedTime(log).compareTo(since) < 0) {
          continue;
        }
        try (Stream<String> lines = Files.lines(log, StandardCharsets.UTF_8)) {
          lines.forEach(
              l -> {
                LINES.incrementAndGet();
                BYTES.addAndGet(l.length() + 1L);
                LogScan.scan(l, log.toString());
              });
        }
        scanned.add(log);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return scanned;
  }

  private static void write(List<Path> children) {
    List<LogScan.Leak> leaks = LogScan.leaks();
    StringBuilder r = new StringBuilder();
    r.append("lines: ").append(LINES.get()).append('\n');
    r.append("bytes: ").append(BYTES.get()).append('\n');
    r.append("child logs: ").append(children.size()).append('\n');
    r.append("values: ").append(LogScan.values()).append('\n');
    r.append("shapes: ").append(LogScan.shapes()).append('\n');
    r.append("leaks: ").append(leaks.size()).append('\n');
    for (LogScan.Leak l : leaks) {
      r.append(l).append('\n');
    }
    try {
      Files.createDirectories(REPORTS);
      Files.writeString(REPORTS.resolve(ProcessHandle.current().pid() + ".txt"), r.toString());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Passes bytes through unchanged and scans each complete line. */
  static final class ScanningStream extends OutputStream {
    private final OutputStream target;
    private final String source;
    private final ByteArrayOutputStream line = new ByteArrayOutputStream();

    ScanningStream(OutputStream target, String source) {
      this.target = target;
      this.source = source;
    }

    @Override
    public synchronized void write(int b) throws IOException {
      target.write(b);
      take(b);
    }

    @Override
    public synchronized void write(byte[] b, int off, int len) throws IOException {
      target.write(b, off, len);
      for (int i = off; i < off + len; i++) {
        take(b[i]);
      }
    }

    private void take(int b) {
      if (b == '\n') {
        emit();
      } else {
        line.write(b);
      }
    }

    private void emit() {
      byte[] bytes = line.toByteArray();
      line.reset();
      int n = bytes.length;
      if (n > 0 && bytes[n - 1] == '\r') {
        n--;
      }
      LINES.incrementAndGet();
      BYTES.addAndGet(bytes.length + 1L);
      LogScan.scan(new String(bytes, 0, n, StandardCharsets.UTF_8), source);
    }

    @Override
    public synchronized void flush() throws IOException {
      target.flush();
    }

    /**
     * Scans a last line that has no newline yet. Not {@link #flush}: a print stream flushes after
     * every write, which can be part of a line.
     */
    synchronized void finish() {
      if (line.size() > 0) {
        emit();
      }
    }
  }
}
