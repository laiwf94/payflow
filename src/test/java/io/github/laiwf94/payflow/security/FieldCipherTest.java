package io.github.laiwf94.payflow.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Base64;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class FieldCipherTest {

  private static final String OLD = "old:" + SecretBox.generateKey();
  private static final String NEW = "new:" + SecretBox.generateKey();
  private static final String CONTEXT = "orders.shipping_address\nacme\n1";

  @Test
  void aFieldIsTextNamingItsKeyAndOpensForItsOwnContextOnly() {
    FieldCipher cipher = new FieldCipher(SecretBox.of(NEW));
    String value = cipher.encrypt("{\"name\":\"Alice Example\"}", CONTEXT);

    assertThat(value).startsWith("sealed:v1:new:").doesNotContain("Alice");
    assertThat(value.split(":", -1)).hasSize(5);
    assertThat(Base64.getDecoder().decode(value.split(":", -1)[3])).hasSize(SecretBox.NONCE_BYTES);
    assertThat(FieldCipher.isEncrypted(value)).isTrue();
    assertThat(FieldCipher.keyId(value)).isEqualTo("new");
    assertThat(cipher.decrypt(value, CONTEXT)).isEqualTo("{\"name\":\"Alice Example\"}");

    assertThatThrownBy(() -> cipher.decrypt(value, "orders.shipping_address\nacme\n2"))
        .as("copied into another order's row")
        .isInstanceOf(SecretBox.CannotOpen.class);
    assertThatThrownBy(() -> cipher.decrypt(value, "webhook_endpoints.secret\nacme\n1"))
        .as("copied into another field")
        .isInstanceOf(SecretBox.CannotOpen.class);
  }

  @Test
  void everyValueGetsItsOwnNonce() {
    FieldCipher cipher = new FieldCipher(SecretBox.of(NEW));
    Set<String> nonces = new HashSet<>();
    Set<String> values = new HashSet<>();
    for (int i = 0; i < 1_000; i++) {
      String v = cipher.encrypt("same", CONTEXT);
      values.add(v);
      nonces.add(v.split(":", -1)[3]);
    }
    assertThat(values).hasSize(1_000);
    assertThat(nonces).hasSize(1_000);
  }

  @Test
  void malformedValuesAreRefusedLikeTamperedOnes() {
    FieldCipher cipher = new FieldCipher(SecretBox.of(NEW));
    String good = cipher.encrypt("x", CONTEXT);
    String[] parts = good.split(":", -1);
    for (String bad :
        new String[] {
          "plain text",
          "sealed:v1:",
          "sealed:v1:new:" + parts[3],
          "sealed:v1::" + parts[3] + ":" + parts[4],
          "sealed:v1:new:" + parts[3] + ":" + parts[4] + ":extra",
          "sealed:v1:new:%%%:" + parts[4],
          "sealed:v2:new:" + parts[3] + ":" + parts[4],
        }) {
      assertThatThrownBy(() -> cipher.decrypt(bad, CONTEXT))
          .as(bad)
          .isInstanceOf(SecretBox.CannotOpen.class);
    }
    assertThat(FieldCipher.isEncrypted(null)).isFalse();
    assertThat(FieldCipher.isEncrypted("{\"country\":\"NL\"}")).isFalse();

    byte[] ct = Base64.getDecoder().decode(parts[4]);
    ct[0] ^= 1;
    String tampered = "sealed:v1:new:" + parts[3] + ":" + Base64.getEncoder().encodeToString(ct);
    assertThatThrownBy(() -> cipher.decrypt(tampered, CONTEXT))
        .isInstanceOf(SecretBox.CannotOpen.class)
        .hasMessageContaining("tampered");
  }

  @Test
  void aRotatedRingOpensOldValuesAndReencryptsThemUnderTheNewKey() {
    FieldCipher before = new FieldCipher(SecretBox.of(OLD));
    String old = before.encrypt("{\"city\":\"Springfield\"}", CONTEXT);
    assertThat(before.retiredKeyIds()).isEmpty();

    FieldCipher rotated = new FieldCipher(SecretBox.of(NEW + "," + OLD));
    assertThat(rotated.sealingKeyId()).isEqualTo("new");
    assertThat(rotated.retiredKeyIds()).containsExactly("old");
    assertThat(rotated.decrypt(old, CONTEXT)).isEqualTo("{\"city\":\"Springfield\"}");

    String again = rotated.reencrypt(old, CONTEXT);
    assertThat(FieldCipher.keyId(again)).isEqualTo("new");
    assertThat(again.split(":", -1)[3]).isNotEqualTo(old.split(":", -1)[3]);

    FieldCipher after = new FieldCipher(SecretBox.of(NEW));
    assertThat(after.decrypt(again, CONTEXT)).isEqualTo("{\"city\":\"Springfield\"}");
    assertThatThrownBy(() -> after.decrypt(old, CONTEXT))
        .as("the old key is gone")
        .isInstanceOf(SecretBox.CannotOpen.class)
        .hasMessageContaining("secret key old is not configured");
  }

  @Test
  void onlyConfiguredKeysAreDurable() {
    assertThat(new FieldCipher(SecretBox.of(NEW)).durable()).isTrue();
    assertThat(new FieldCipher(SecretBox.of("")).durable()).isFalse();
  }

  @Test
  void keysStayOutOfToString() {
    String key = SecretBox.generateKey();
    FieldCipher cipher = new FieldCipher(SecretBox.of("k1:" + key));
    assertThat(cipher.toString()).contains("k1").doesNotContain(key);
  }
}
