package io.github.laiwf94.payflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.laiwf94.payflow.api.ListCursors.InvalidCursor;
import io.github.laiwf94.payflow.api.ListCursors.Listing;
import io.github.laiwf94.payflow.api.ListCursors.Position;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.statistics.Statistics;

/**
 * Fuzzing the listing cursor, which a client hands back on every page. {@link ListCursorsTest}
 * holds the examples; these hold, for any input:
 *
 * <ul>
 *   <li>decoding either names a position this server signed for that listing, merchant and scope,
 *       or throws {@link InvalidCursor}; nothing else escapes, so the API answers 400;
 *   <li>any position, merchant and scope round-trip, with one spelling per cursor;
 *   <li>changing any one character, or any one bit of the bytes, is refused;
 *   <li>a cursor never crosses to another listing, merchant, scope or secret.
 * </ul>
 */
class ListCursorsFuzzProperties {

  private static final String SECRET = "fuzz-cursor-secret-0123456789abcdef";
  private static final String ALPHABET =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

  private final ListCursors cursors = ListCursors.of(SECRET);

  @Property(tries = 3000)
  void anyStringDecodesOnlyToInvalidCursor(
      @ForAll("listings") Listing listing,
      @ForAll("merchants") String merchant,
      @ForAll("cursorLike") String cursor) {
    assertThatThrownBy(() -> cursors.decode(listing, merchant, "scope", cursor))
        .isExactlyInstanceOf(InvalidCursor.class);
  }

  @Property(tries = 1000)
  void anyPositionRoundTripsWithOneSpelling(
      @ForAll("listings") Listing listing,
      @ForAll("merchants") String merchant,
      @ForAll("scopes") String scope,
      @ForAll("positions") Position at) {
    String cursor = cursors.encode(listing, merchant, scope, at);
    assertThat(cursor).hasSize(55).matches("[A-Za-z0-9_-]+");
    assertThat(cursors.decode(listing, merchant, scope, cursor)).isEqualTo(at);
    ListCursors rotated = ListCursors.of("other-secret-0123456789abcdefghijk," + SECRET);
    assertThat(rotated.decode(listing, merchant, scope, cursor))
        .as("an instance that verifies with the secret as its second one")
        .isEqualTo(at);
  }

  @Property(tries = 2000)
  void changingOneCharacterIsRefused(
      @ForAll("positions") Position at,
      @ForAll @IntRange(min = 0, max = 54) int index,
      @ForAll @IntRange(min = 1, max = 63) int shift) {
    String cursor = cursors.encode(Listing.ORDERS, "acme", "", at);
    char replacement = ALPHABET.charAt((ALPHABET.indexOf(cursor.charAt(index)) + shift) % 64);
    String changed = cursor.substring(0, index) + replacement + cursor.substring(index + 1);
    assertThatThrownBy(() -> cursors.decode(Listing.ORDERS, "acme", "", changed))
        .isExactlyInstanceOf(InvalidCursor.class);
    Statistics.label("part")
        .collect(index < 33 ? "body" : index == 54 ? "last character" : "signature");
  }

  @Property(tries = 2000)
  void flippingOneBitIsRefused(
      @ForAll("positions") Position at, @ForAll @IntRange(min = 0, max = 40 * 8 + 7) int bit) {
    String cursor = cursors.encode(Listing.WEBHOOK_DELIVERIES, "acme", "endpoint", at);
    byte[] raw = java.util.Base64.getUrlDecoder().decode(cursor);
    raw[bit / 8] ^= (byte) (1 << (bit % 8));
    String changed = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
    assertThatThrownBy(
            () -> cursors.decode(Listing.WEBHOOK_DELIVERIES, "acme", "endpoint", changed))
        .isExactlyInstanceOf(InvalidCursor.class);
  }

  @Property(tries = 1000)
  void aCursorNeverCrossesToAnotherListing(
      @ForAll("positions") Position at,
      @ForAll("merchants") String merchant,
      @ForAll("scopes") String scope,
      @ForAll("merchants") String otherMerchant,
      @ForAll("scopes") String otherScope) {
    String cursor = cursors.encode(Listing.ORDERS, merchant, scope, at);
    assertThatThrownBy(() -> cursors.decode(Listing.WEBHOOK_DELIVERIES, merchant, scope, cursor))
        .isExactlyInstanceOf(InvalidCursor.class);
    if (!otherMerchant.equals(merchant)) {
      assertThatThrownBy(() -> cursors.decode(Listing.ORDERS, otherMerchant, scope, cursor))
          .isExactlyInstanceOf(InvalidCursor.class);
    }
    if (!otherScope.equals(scope)) {
      assertThatThrownBy(() -> cursors.decode(Listing.ORDERS, merchant, otherScope, cursor))
          .isExactlyInstanceOf(InvalidCursor.class);
    }
    assertThatThrownBy(
            () ->
                ListCursors.of("another-secret-0123456789abcdefghij")
                    .decode(Listing.ORDERS, merchant, scope, cursor))
        .isExactlyInstanceOf(InvalidCursor.class);
  }

  @Provide
  Arbitrary<Listing> listings() {
    return Arbitraries.of(Listing.class);
  }

  @Provide
  Arbitrary<String> merchants() {
    return Arbitraries.oneOf(
        Arbitraries.of("acme", "globex"),
        Arbitraries.strings()
            .withChars("abcdefghijklmnopqrstuvwxyz0123456789_")
            .ofMinLength(1)
            .ofMaxLength(20));
  }

  /** Canonical filter strings are built by the listings; any text must work, newlines included. */
  @Provide
  Arbitrary<String> scopes() {
    return Arbitraries.oneOf(
        Arbitraries.of("", "state=FAILED", "currency=EUR\nreference=r-1"),
        Arbitraries.strings().ofMaxLength(60));
  }

  /** Database timestamps, in microseconds, over the whole range a cursor can carry. */
  @Provide
  Arbitrary<Position> positions() {
    Arbitrary<Instant> times =
        Arbitraries.oneOf(
            Arbitraries.longs()
                .between(
                    ChronoUnit.MICROS.between(Instant.EPOCH, Instant.parse("1900-01-01T00:00:00Z")),
                    ChronoUnit.MICROS.between(
                        Instant.EPOCH, Instant.parse("9999-12-31T23:59:59.999999Z")))
                .map(us -> Instant.EPOCH.plus(us, ChronoUnit.MICROS)),
            Arbitraries.of(Instant.EPOCH, Instant.parse("2026-11-02T09:30:00.123456Z")));
    Arbitrary<UUID> ids =
        Combinators.combine(Arbitraries.longs(), Arbitraries.longs()).as(UUID::new);
    return Combinators.combine(times, ids).as(Position::new);
  }

  /**
   * Strings shaped like cursors (55 characters of the alphabet, with and without padding and
   * foreign characters), random text, and real cursors signed for another merchant.
   */
  @Provide
  Arbitrary<String> cursorLike() {
    Arbitrary<String> shaped = Arbitraries.strings().withChars(ALPHABET).ofLength(55);
    Arbitrary<String> nearly =
        Arbitraries.strings().withChars(ALPHABET + "=+/ .\u00e9").ofMinLength(53).ofMaxLength(57);
    Arbitrary<String> signedElsewhere =
        positions().map(p -> cursors.encode(Listing.ORDERS, "somebody-else", "scope", p));
    return Arbitraries.oneOf(
        shaped, nearly, signedElsewhere, Arbitraries.strings().ofMaxLength(120));
  }
}
