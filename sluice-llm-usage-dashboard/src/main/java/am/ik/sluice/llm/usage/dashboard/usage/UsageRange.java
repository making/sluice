package am.ik.sluice.llm.usage.dashboard.usage;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.stream.LongStream;

/**
 * The UTC days a view covers. A daily aggregate's {@code day} is UTC, so every preset and
 * custom bound is a UTC day, whatever the reader's local date is.
 *
 * @param from the first day, inclusive
 * @param to the last day, inclusive
 * @param preset the control that produced it
 */
public record UsageRange(LocalDate from, LocalDate to, Preset preset) {

	/** The longest span a view asks for; a larger custom span is clamped. */
	private static final int MAX_DAYS = 366;

	public UsageRange {
		if (from == null || to == null) {
			throw new IllegalArgumentException("a range needs both days");
		}
		if (from.isAfter(to)) {
			LocalDate swap = from;
			from = to;
			to = swap;
		}
		if (ChronoUnit.DAYS.between(from, to) >= MAX_DAYS) {
			from = to.minusDays(MAX_DAYS - 1L);
		}
	}

	public enum Preset {

		TODAY("today", "Today"), SEVEN_DAYS("7d", "7 days"), THIRTY_DAYS("30d", "30 days"), CUSTOM("custom", "Custom");

		private final String id;

		private final String label;

		Preset(String id, String label) {
			this.id = id;
			this.label = label;
		}

		public String id() {
			return this.id;
		}

		public String label() {
			return this.label;
		}

		static Preset of(@org.jspecify.annotations.Nullable String id) {
			if (id != null) {
				for (Preset preset : values()) {
					if (preset.id.equalsIgnoreCase(id.strip())) {
						return preset;
					}
				}
			}
			return SEVEN_DAYS;
		}

	}

	/** The default range: the last seven UTC days, today included. */
	public static UsageRange defaultRange(LocalDate today) {
		return preset(Preset.SEVEN_DAYS, today);
	}

	public static UsageRange preset(Preset preset, LocalDate today) {
		return switch (preset) {
			case TODAY -> new UsageRange(today, today, preset);
			case SEVEN_DAYS -> new UsageRange(today.minusDays(6), today, preset);
			case THIRTY_DAYS -> new UsageRange(today.minusDays(29), today, preset);
			case CUSTOM -> defaultRange(today);
		};
	}

	/**
	 * Parses the query parameters. An unknown preset or an invalid custom bound falls
	 * back to the default range, so a hand-edited URL never fails the page.
	 */
	public static UsageRange parse(@org.jspecify.annotations.Nullable String range,
			@org.jspecify.annotations.Nullable String from, @org.jspecify.annotations.Nullable String to,
			LocalDate today) {
		Preset preset = Preset.of(range);
		if (preset != Preset.CUSTOM) {
			return preset(preset, today);
		}
		try {
			LocalDate start = LocalDate.parse(from == null ? "" : from.strip());
			LocalDate end = LocalDate.parse(to == null ? "" : to.strip());
			return new UsageRange(start, end, Preset.CUSTOM);
		}
		catch (DateTimeParseException e) {
			return defaultRange(today);
		}
	}

	public List<LocalDate> days() {
		return LongStream.rangeClosed(0, ChronoUnit.DAYS.between(this.from, this.to))
			.mapToObj(this.from::plusDays)
			.toList();
	}

	public long startMillis() {
		return this.from.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
	}

	public long endMillisExclusive() {
		return this.to.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
	}

	public String label() {
		if (this.from.equals(this.to)) {
			return this.from + " (UTC)";
		}
		return this.from + " — " + this.to + " (UTC)";
	}

	public String fromValue() {
		return this.from.format(DateTimeFormatter.ISO_LOCAL_DATE);
	}

	public String toValue() {
		return this.to.format(DateTimeFormatter.ISO_LOCAL_DATE);
	}

	/** The query string carrying this range, for links that keep it. */
	public String query() {
		if (this.preset == Preset.CUSTOM) {
			return "range=custom&from=" + fromValue() + "&to=" + toValue();
		}
		return "range=" + this.preset.id();
	}

	public String presetLabel() {
		return this.preset.label().toLowerCase(Locale.ROOT);
	}

}
