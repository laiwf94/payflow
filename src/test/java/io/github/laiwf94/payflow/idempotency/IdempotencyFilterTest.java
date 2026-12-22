package io.github.laiwf94.payflow.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.laiwf94.payflow.security.ApiKeyFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletResponse;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

class IdempotencyFilterTest {

  @Test
  void anUnreachableDatabaseIs503AndTheRequestDoesNotRun() throws Exception {
    IdempotencyStore store = mock(IdempotencyStore.class);
    when(store.claim(any(), any(), any(), any(), any()))
        .thenThrow(new CannotGetJdbcConnectionException("down"));
    IdempotencyFilter filter =
        new IdempotencyFilter(
            store,
            mock(TransactionTemplate.class),
            new ObjectMapper(),
            new SimpleMeterRegistry(),
            io.github.laiwf94.payflow.security.SecretBox.of(
                "k1:" + io.github.laiwf94.payflow.security.SecretBox.generateKey()));
    MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/orders");
    req.addHeader(IdempotencyFilter.HEADER, "k-1");
    req.setAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE, "acme");
    req.setContent("{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    MockHttpServletResponse res = new MockHttpServletResponse();
    FilterChain chain =
        (rq, rs) -> {
          throw new AssertionError("the request must not run without its key");
        };
    filter.doFilter(req, res, chain);
    assertThat(res.getStatus()).isEqualTo(503);
    assertThat(res.getContentAsString()).contains("\"code\":\"unavailable\"");
  }

  private static IdempotencyFilter filter(IdempotencyStore store, TransactionTemplate tx) {
    return new IdempotencyFilter(
        store,
        tx,
        new ObjectMapper(),
        new SimpleMeterRegistry(),
        io.github.laiwf94.payflow.security.SecretBox.of(
            "k1:" + io.github.laiwf94.payflow.security.SecretBox.generateKey()));
  }

  private static MockHttpServletRequest post() {
    MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/orders/x/cancel");
    req.addHeader(IdempotencyFilter.HEADER, "k-1");
    req.setAttribute(ApiKeyFilter.MERCHANT_ATTRIBUTE, "acme");
    return req;
  }

  /**
   * The key is claimed, then the request's transaction can't start because the pool has no
   * connection in time, and the claim can't be released either: still a 503 to retry with the same
   * key, never a 500 from the container.
   */
  @Test
  void aTransactionThatCantStartIs503WithTheKeyLeftToRetry() throws Exception {
    IdempotencyStore store = mock(IdempotencyStore.class);
    when(store.claim(any(), any(), any(), any(), any()))
        .thenReturn(new IdempotencyStore.Claim.Proceed(UUID.randomUUID()));
    doThrow(new CannotGetJdbcConnectionException("down")).when(store).release(any(), any(), any());
    TransactionTemplate tx = mock(TransactionTemplate.class);
    doThrow(
            new CannotCreateTransactionException(
                "Could not open JDBC Connection for transaction",
                new SQLTransientConnectionException("Connection is not available")))
        .when(tx)
        .executeWithoutResult(any());
    MockHttpServletResponse res = new MockHttpServletResponse();
    filter(store, tx).doFilter(post(), res, (rq, rs) -> {});
    assertThat(res.getStatus()).isEqualTo(503);
    assertThat(res.getContentAsString()).contains("\"code\":\"unavailable\"");
    verify(store).release(eq("acme"), eq("k-1"), any());
  }

  /**
   * The request ran and its answer was stored, then the commit lost its connection: the answer that
   * leaked into the response is dropped for a 503, and a retry with the key replays the stored
   * answer if the commit happened, or runs the request again if it didn't.
   */
  @Test
  void aCommitThatLosesItsConnectionIs503NotTheUncommittedAnswer() throws Exception {
    IdempotencyStore store = mock(IdempotencyStore.class);
    when(store.claim(any(), any(), any(), any(), any()))
        .thenReturn(new IdempotencyStore.Claim.Proceed(UUID.randomUUID()));
    when(store.complete(any(), any(), any(), anyInt(), any(), any())).thenReturn(true);
    TransactionTemplate tx = mock(TransactionTemplate.class);
    doAnswer(
            inv -> {
              Consumer<TransactionStatus> work = inv.getArgument(0);
              work.accept(new SimpleTransactionStatus());
              throw new TransactionSystemException(
                  "Could not commit JDBC transaction",
                  new SQLException("An I/O error occurred while sending to the backend", "08006"));
            })
        .when(tx)
        .executeWithoutResult(any());
    MockHttpServletResponse res = new MockHttpServletResponse();
    filter(store, tx)
        .doFilter(
            post(),
            res,
            (rq, rs) -> {
              ((HttpServletResponse) rs).setStatus(202);
              ((HttpServletResponse) rs).setHeader("Location", "/v1/orders/x");
              rs.getWriter().write("{\"id\":\"x\"}");
            });
    assertThat(res.getStatus()).isEqualTo(503);
    assertThat(res.getHeader("Location")).isNull();
    assertThat(res.getContentAsString())
        .contains("\"code\":\"unavailable\"")
        .doesNotContain("\"id\":\"x\"");
  }

  /** A failure that isn't the database going away is not dressed up as one. */
  @Test
  void aBugIsStillABug() {
    IdempotencyStore store = mock(IdempotencyStore.class);
    when(store.claim(any(), any(), any(), any(), any()))
        .thenReturn(new IdempotencyStore.Claim.Proceed(UUID.randomUUID()));
    TransactionTemplate tx = mock(TransactionTemplate.class);
    doThrow(new IllegalStateException("bug")).when(tx).executeWithoutResult(any());
    assertThatThrownBy(
            () -> filter(store, tx).doFilter(post(), new MockHttpServletResponse(), (q, r) -> {}))
        .hasMessage("bug");
    assertThat(IdempotencyFilter.databaseUnreachable(new IllegalStateException("bug"))).isFalse();
    assertThat(
            IdempotencyFilter.databaseUnreachable(
                new TransactionSystemException("x", new SQLException("unique", "23505"))))
        .isFalse();
  }
}
