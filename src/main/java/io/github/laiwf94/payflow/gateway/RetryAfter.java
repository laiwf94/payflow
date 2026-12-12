package io.github.laiwf94.payflow.gateway;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads a {@code Retry-After} header (RFC 9110, section 10.2.3): either a whole number of seconds
 * or an HTTP date. Recipients have to accept all three date formats, so the two obsolete ones are
 * read as well as IMF-fixdate. The day name is not checked against the date: it adds nothing, and a
 * provider that gets it wrong still means the date.
 */
final class RetryAfter {

  /** Longer than any pause we would honour; a longer number is read as this many seconds. */
  private static final int MAX_SECONDS_DIGITS = 9;

  private static final Duration MAX = Duration.ofSeconds(999_999_999);

  private static final List<String> MONTHS =
      List.of("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec");

  private static final String DAY = "(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)";
  private static final String LONG_DAY =
      "(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)";
  private static final String MONTH = "(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)";
  private static final String TIME = "(\\d{2}):(\\d{2}):(\\d{2})";

  /** {@code Sun, 06 Nov 1994 08:49:37 GMT} */
  private static final Pattern IMF_FIXDATE =
      Pattern.compile(DAY + ", (\\d{2}) " + MONTH + " (\\d{4}) " + TIME + " GMT");

  /** {@code Sunday, 06-Nov-94 08:49:37 GMT} */
  private static final Pattern RFC_850 =
      Pattern.compile(LONG_DAY + ", (\\d{2})-" + MONTH + "-(\\d{2}) " + TIME + " GMT");

  /** {@code Sun Nov 6 08:49:37 1994} */
  private static final Pattern ASCTIME =
      Pattern.compile(DAY + " " + MONTH + " ([ \\d]\\d) " + TIME + " (\\d{4})");

  private static final Pattern SECONDS = Pattern.compile("\\d+");

  private RetryAfter() {}

  /**
   * How long {@code value} asks the caller to wait, as of {@code now}: empty when there is no
   * header or it is neither form. A date in the past is a wait of zero.
   */
  static Optional<Duration> parse(String value, Instant now) {
    if (value == null) {
      return Optional.empty();
    }
    String v = value.strip();
    if (SECONDS.matcher(v).matches()) {
      String digits = v.replaceFirst("^0+(?=\\d)", "");
      return Optional.of(
          digits.length() > MAX_SECONDS_DIGITS ? MAX : Duration.ofSeconds(Long.parseLong(digits)));
    }
    return date(v, now).map(d -> d.isAfter(now) ? Duration.between(now, d) : Duration.ZERO);
  }

  /** The instant an HTTP date in any of the three formats names. */
  static Optional<Instant> date(String v, Instant now) {
    Matcher m = IMF_FIXDATE.matcher(v);
    if (m.matches()) {
      return at(Integer.parseInt(m.group(3)), m.group(2), m.group(1), m, 4);
    }
    m = RFC_850.matcher(v);
    if (m.matches()) {
      return at(fullYear(Integer.parseInt(m.group(3)), now), m.group(2), m.group(1), m, 4);
    }
    m = ASCTIME.matcher(v);
    if (m.matches()) {
      return at(Integer.parseInt(m.group(6)), m.group(1), m.group(2).strip(), m, 3);
    }
    return Optional.empty();
  }

  /**
   * The year with these last two digits that is at most 50 years ahead: RFC 9110 reads one that
   * would be more than 50 years in the future as the most recent past year with those digits.
   */
  static int fullYear(int twoDigits, Instant now) {
    int thisYear = now.atZone(ZoneOffset.UTC).getYear();
    int year = thisYear - Math.floorMod(thisYear, 100) + twoDigits;
    if (year > thisYear + 50) {
      return year - 100;
    }
    return year <= thisYear - 50 ? year + 100 : year;
  }

  private static Optional<Instant> at(int year, String month, String day, Matcher m, int time) {
    try {
      return Optional.of(
          LocalDateTime.of(
                  year,
                  MONTHS.indexOf(month) + 1,
                  Integer.parseInt(day),
                  Integer.parseInt(m.group(time)),
                  Integer.parseInt(m.group(time + 1)),
                  Integer.parseInt(m.group(time + 2)))
              .toInstant(ZoneOffset.UTC));
    } catch (DateTimeException e) {
      // 30 Feb, 25:00, a leap second: not a date we can wait for.
      return Optional.empty();
    }
  }
}
