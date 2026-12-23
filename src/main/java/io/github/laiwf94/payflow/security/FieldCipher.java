package io.github.laiwf94.payflow.security;

import java.util.Base64;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Encrypts single database fields that hold personal data or secrets, as text a {@code text} column
 * stores: {@code sealed:v1:<key id>:<nonce>:<ciphertext>}, the last two base64. The crypto is
 * {@link SecretBox}'s AES-256-GCM under {@code PAYFLOW_SECRET_KEYS}: a fresh random 96-bit nonce
 * per value, a 128-bit tag, and a context naming the field and its row bound in as associated data,
 * so a value copied into another row or field fails to open instead of being read as that row's.
 *
 * <p>Each value carries the id of the key that sealed it. Rotation is: deploy {@code new,old} (the
 * first seals, every key opens); the re-encryption job ({@link FieldReencryptor}) reseals whatever
 * a retired key sealed; drop {@code old} once it reports nothing left. The key id is the third
 * {@code :}-separated part, so SQL can find stale values with {@code split_part(v, ':', 3)}.
 */
public final class FieldCipher {

  /** Every encrypted field starts with this. */
  public static final String PREFIX = "sealed:v1:";

  private static final Pattern COLON = Pattern.compile(":");

  private final SecretBox box;

  public FieldCipher(SecretBox box) {
    this.box = box;
  }

  /** Encrypts {@code plaintext} for the field and row {@code context} names. */
  public String encrypt(String plaintext, String context) {
    return encode(box.seal(plaintext, context));
  }

  /**
   * Decrypts a value {@link #encrypt} made for the same {@code context}.
   *
   * @throws SecretBox.CannotOpen when it is malformed, was tampered with, was made for another
   *     context, or its key is not configured
   */
  public String decrypt(String value, String context) {
    return box.open(decode(value), context);
  }

  /**
   * Decrypts and encrypts again under the sealing key, with a fresh nonce: what the re-encryption
   * job does to each stale value.
   */
  public String reencrypt(String value, String context) {
    return encrypt(decrypt(value, context), context);
  }

  /** Whether {@code value} looks like an encrypted field, without checking that it opens. */
  public static boolean isEncrypted(String value) {
    return value != null && value.startsWith(PREFIX);
  }

  /**
   * The id of the key that sealed {@code value}.
   *
   * @throws SecretBox.CannotOpen when it isn't an encrypted field
   */
  public static String keyId(String value) {
    return decode(value).keyId();
  }

  /**
   * Whether what this seals can be opened after a restart and by other instances, which a field
   * that outlives a request needs: false when {@code PAYFLOW_SECRET_KEYS} is unset and the key is
   * this process's own random one.
   */
  public boolean durable() {
    return !box.ephemeral();
  }

  /** The id of the key that seals new values. */
  public String sealingKeyId() {
    return box.sealingKeyId();
  }

  /**
   * The configured keys that open but no longer seal, in the order configured: values sealed with
   * one of them are what the re-encryption job looks for.
   */
  public List<String> retiredKeyIds() {
    return box.keyIds().stream().filter(id -> !id.equals(box.sealingKeyId())).toList();
  }

  /** The sealed value in the text form a column stores. */
  public static String encode(SecretBox.Sealed s) {
    Base64.Encoder b64 = Base64.getEncoder();
    return PREFIX
        + s.keyId()
        + ":"
        + b64.encodeToString(s.nonce())
        + ":"
        + b64.encodeToString(s.ciphertext());
  }

  /**
   * Parses {@link #encode}'s text form.
   *
   * @throws SecretBox.CannotOpen when it isn't one
   */
  public static SecretBox.Sealed decode(String value) {
    if (!isEncrypted(value)) {
      throw new SecretBox.CannotOpen("not an encrypted field");
    }
    String[] parts = COLON.split(value.substring(PREFIX.length()), -1);
    if (parts.length != 3 || parts[0].isEmpty()) {
      throw new SecretBox.CannotOpen("not an encrypted field");
    }
    try {
      Base64.Decoder b64 = Base64.getDecoder();
      return new SecretBox.Sealed(parts[0], b64.decode(parts[1]), b64.decode(parts[2]));
    } catch (IllegalArgumentException e) {
      throw new SecretBox.CannotOpen("not an encrypted field");
    }
  }

  @Override
  public String toString() {
    return "FieldCipher[" + box + "]";
  }
}
