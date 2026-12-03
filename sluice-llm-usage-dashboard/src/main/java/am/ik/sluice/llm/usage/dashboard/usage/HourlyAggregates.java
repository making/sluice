package am.ik.sluice.llm.usage.dashboard.usage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Hourly aggregation of the detail rows: the window's hours zero-filled, with the errors
 * ({@code error} or {@code status_*}) and the {@code cut}s counted apart.
 */
public final class HourlyAggregates {

	private HourlyAggregates() {
	}

	/**
	 * One hour's totals. {@code durationMs} sums its request durations (the mean is that
	 * over its requests) and {@code maxDurationMs} is its slowest request.
	 */
	public record Hour(long hour, long requests, long errors, long cut, long inputTokens, long outputTokens,
			long cacheReadTokens, long cacheCreationTokens, long durationMs, long maxDurationMs) {

		public long tokens() {
			return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
		}

		public long meanDurationMs() {
			return this.requests == 0 ? 0 : this.durationMs / this.requests;
		}

	}

	/** The window's totals. */
	public record Totals(long requests, long errors, long cut, long inputTokens, long outputTokens,
			long cacheReadTokens, long cacheCreationTokens) {

		public static final Totals ZERO = new Totals(0, 0, 0, 0, 0, 0, 0);

		public Totals plus(Totals other) {
			return new Totals(this.requests + other.requests, this.errors + other.errors, this.cut + other.cut,
					this.inputTokens + other.inputTokens, this.outputTokens + other.outputTokens,
					this.cacheReadTokens + other.cacheReadTokens, this.cacheCreationTokens + other.cacheCreationTokens);
		}

		public long tokens() {
			return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
		}

	}

	/** Every hour of the window, hours without rows carrying zeros. */
	public static List<Hour> hours(List<HourlyRow> rows, HourlyWindow window) {
		Map<Long, Totals> sums = new LinkedHashMap<>();
		Map<Long, Long> errors = new LinkedHashMap<>();
		Map<Long, Long> cuts = new LinkedHashMap<>();
		Map<Long, Long> durations = new LinkedHashMap<>();
		Map<Long, Long> slowest = new LinkedHashMap<>();
		for (HourlyRow row : rows) {
			sums.merge(row.hour(), of(row), Totals::plus);
			durations.merge(row.hour(), row.durationMs(), Long::sum);
			slowest.merge(row.hour(), row.maxDurationMs(), Math::max);
			if (isError(row.outcome())) {
				errors.merge(row.hour(), row.requests(), Long::sum);
			}
			if (isCut(row.outcome())) {
				cuts.merge(row.hour(), row.requests(), Long::sum);
			}
		}
		List<Hour> hours = new ArrayList<>(window.hourBuckets().size());
		for (long hour : window.hourBuckets()) {
			Totals totals = sums.getOrDefault(hour, Totals.ZERO);
			hours.add(new Hour(hour, totals.requests(), errors.getOrDefault(hour, 0L), cuts.getOrDefault(hour, 0L),
					totals.inputTokens(), totals.outputTokens(), totals.cacheReadTokens(), totals.cacheCreationTokens(),
					durations.getOrDefault(hour, 0L), slowest.getOrDefault(hour, 0L)));
		}
		return hours;
	}

	public static Totals totals(List<HourlyRow> rows) {
		Totals totals = Totals.ZERO;
		for (HourlyRow row : rows) {
			totals = totals.plus(of(row));
		}
		return totals;
	}

	/** The window's outcomes, summed across its hours. */
	public static List<OutcomeRow> outcomes(List<HourlyRow> rows) {
		Map<String, OutcomeRow> outcomes = new LinkedHashMap<>();
		for (HourlyRow row : rows) {
			outcomes.merge(row.outcome(),
					new OutcomeRow(row.outcome(), row.requests(), row.inputTokens(), row.outputTokens(),
							row.cacheReadTokens(), row.cacheCreationTokens(), row.durationMs(), row.maxDurationMs()),
					(left, right) -> new OutcomeRow(left.outcome(), left.requests() + right.requests(),
							left.inputTokens() + right.inputTokens(), left.outputTokens() + right.outputTokens(),
							left.cacheReadTokens() + right.cacheReadTokens(),
							left.cacheCreationTokens() + right.cacheCreationTokens(),
							left.durationMs() + right.durationMs(),
							Math.max(left.maxDurationMs(), right.maxDurationMs())));
		}
		return List.copyOf(outcomes.values());
	}

	/** The window's APIs, summed across hours and outcomes. */
	public static List<ApiRow> byApi(List<HourlyRow> rows) {
		Map<String, Long> requests = new LinkedHashMap<>();
		for (HourlyRow row : rows) {
			requests.merge(row.api(), row.requests(), Long::sum);
		}
		List<ApiRow> apis = new ArrayList<>(requests.size());
		requests.forEach((api, count) -> apis.add(new ApiRow(api, count)));
		apis.sort(Comparator.comparingLong(ApiRow::requests).reversed().thenComparing(ApiRow::api));
		return apis;
	}

	private static Totals of(HourlyRow row) {
		return new Totals(row.requests(), isError(row.outcome()) ? row.requests() : 0,
				isCut(row.outcome()) ? row.requests() : 0, row.inputTokens(), row.outputTokens(), row.cacheReadTokens(),
				row.cacheCreationTokens());
	}

	private static boolean isError(String outcome) {
		return "error".equals(outcome) || outcome.startsWith("status_");
	}

	private static boolean isCut(String outcome) {
		return "cut".equals(outcome);
	}

}
