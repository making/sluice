package am.ik.sluice.llm.usage.dashboard.usage;

import java.time.Instant;
import java.util.List;
import java.util.stream.LongStream;

/**
 * The recent hours an hourly view covers: the last 6, 24, 48 or 168 hours, ending now.
 * The hours are epoch buckets of the detail records' {@code started_at}; display labels
 * are local time.
 *
 * @param hours the window's length
 * @param start the first instant, inclusive
 * @param end the last instant, exclusive; now when the page is built
 */
public record HourlyWindow(int hours, Instant start, Instant end) {

	public static final List<Integer> PRESETS = List.of(6, 24, 48, 168);

	private static final long HOUR_MILLIS = 3_600_000L;

	public HourlyWindow {
		if (hours <= 0) {
			hours = 24;
		}
		if (end.isBefore(start)) {
			throw new IllegalArgumentException("the window ends before it starts");
		}
	}

	/** Parses {@code hours}; an unknown value falls back to the last 24 hours. */
	public static HourlyWindow parse(@org.jspecify.annotations.Nullable String hours, Instant now) {
		int parsed = 24;
		if (hours != null) {
			try {
				int value = Integer.parseInt(hours.strip());
				if (PRESETS.contains(value)) {
					parsed = value;
				}
			}
			catch (NumberFormatException e) {
				// the default
			}
		}
		return new HourlyWindow(parsed, now.minusSeconds(parsed * 3600L), now);
	}

	/** The epoch hour of the first bucket. */
	public long fromHour() {
		return Math.floorDiv(this.start.toEpochMilli(), HOUR_MILLIS);
	}

	/**
	 * The epoch hour of the last bucket; a window ending exactly on the hour ends before
	 * it.
	 */
	public long toHour() {
		return Math.floorDiv(this.end.toEpochMilli() - 1, HOUR_MILLIS);
	}

	public List<Long> hourBuckets() {
		return LongStream.rangeClosed(fromHour(), toHour()).boxed().toList();
	}

	public String label() {
		return this.hours == 168 ? "Last 7 days" : "Last " + this.hours + " hours";
	}

	public String query() {
		return "hours=" + this.hours;
	}

	public String hoursValue() {
		return Integer.toString(this.hours);
	}

}
