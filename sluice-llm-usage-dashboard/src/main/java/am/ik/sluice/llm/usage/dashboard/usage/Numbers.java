package am.ik.sluice.llm.usage.dashboard.usage;

import java.util.Locale;

/**
 * The figures the views show: grouped counts in tables, and a compact form for the
 * chart's axis.
 */
public final class Numbers {

	private static final String[] UNITS = { "K", "M", "B", "T" };

	private Numbers() {
	}

	/** {@code 0}, {@code 1,234}, {@code 12,904,336}. */
	public static String count(long value) {
		return String.format(Locale.ROOT, "%,d", value);
	}

	/** {@code 0}, {@code 1.2K}, {@code 48.2M}, {@code 1.1B}. */
	public static String compact(long value) {
		if (value < 1_000) {
			return Long.toString(value);
		}
		double scaled = value;
		int unit = -1;
		while (scaled >= 1_000 && unit < UNITS.length - 1) {
			scaled /= 1_000;
			unit++;
		}
		return (scaled < 100 ? String.format(Locale.ROOT, "%.1f%s", scaled, UNITS[unit])
				: String.format(Locale.ROOT, "%.0f%s", scaled, UNITS[unit]));
	}

	/** {@code 0%}, {@code 0.24%}, {@code 12.5%}. */
	public static String percent(long part, long total) {
		if (total <= 0) {
			return "0%";
		}
		double percent = part * 100.0 / total;
		if (percent > 0 && percent < 0.01) {
			return "<0.01%";
		}
		return String.format(Locale.ROOT, percent < 1 ? "%.2f%%" : "%.1f%%", percent);
	}

	/** The share of a total, for a table row. */
	public static String share(long part, long total) {
		return percent(part, total);
	}

	/** {@code 0.4}, {@code 85}, {@code 1.2K}: a rate, one decimal only while small. */
	public static String rate(double perSecond) {
		if (perSecond < 10) {
			return String.format(Locale.ROOT, "%.1f", perSecond);
		}
		return String.format(Locale.ROOT, "%.0f", perSecond);
	}

	/** {@code 520 ms}, {@code 1.4 s}, {@code 12m 03s}. */
	public static String duration(long millis) {
		if (millis < 1_000) {
			return millis + " ms";
		}
		if (millis < 60_000) {
			return String.format(Locale.ROOT, "%.1f s", millis / 1_000.0);
		}
		long seconds = millis / 1_000;
		return String.format(Locale.ROOT, "%dm %02ds", seconds / 60, seconds % 60);
	}

}
