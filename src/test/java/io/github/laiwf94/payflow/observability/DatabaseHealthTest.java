package io.github.laiwf94.payflow.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;

class DatabaseHealthTest {

  private final DataSource dataSource = mock(DataSource.class);
  private final Connection connection = mock(Connection.class);

  @Test
  void upWhenTheConnectionAnswersInTime() throws SQLException {
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.isValid(2)).thenReturn(true);

    assertThat(new DatabaseHealth(dataSource).health().getStatus()).isEqualTo(Status.UP);
    // A bounded check, and the connection goes back to the pool.
    verify(connection).isValid(2);
    verify(connection).close();
  }

  @Test
  void downWhenTheConnectionDoesNotAnswerInTime() throws SQLException {
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.isValid(2)).thenReturn(false);

    var health = new DatabaseHealth(dataSource).health();

    assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    assertThat(health.getDetails()).containsEntry("reason", "no answer within 2 s");
    verify(connection).close();
  }

  @Test
  void downWhenNoConnectionCanBeBorrowed() throws SQLException {
    when(dataSource.getConnection())
        .thenThrow(new SQLTransientConnectionException("connection is not available"));

    var health = new DatabaseHealth(dataSource).health();

    assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    assertThat(health.getDetails().get("error").toString()).contains("connection is not available");
  }
}
