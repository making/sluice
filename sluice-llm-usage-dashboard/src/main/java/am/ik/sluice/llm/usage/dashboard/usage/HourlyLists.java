package am.ik.sluice.llm.usage.dashboard.usage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The hourly list's per-name aggregation: the window's requests, errors and tokens of
 * each route, model or client, and the last hour it was seen.
 */
public final class HourlyLists {

	private HourlyLists() {
	}

	/** One named row of an hourly list. */
	public record NameBucket(String name, long requests, long errors, long inputTokens, long outputTokens,
			long cacheReadTokens, long cacheCreationTokens, long lastHour, long durationMs) {

		public long tokens() {
			return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
		}

		public long meanDurationMs() {
			return this.requests == 0 ? 0 : this.durationMs / this.requests;
		}

		/** Output tokens a second of the name's wall time carried, over its requests. */
		public double outputTokensPerSecond() {
			return this.durationMs == 0 ? 0 : this.outputTokens * 1_000.0 / this.durationMs;
		}

	}

	/** The names, most requests first; a tie breaks on the name. */
	public static List<NameBucket> list(List<HourlyDimensionRow> rows) {
		Map<String, NameBucket> buckets = new LinkedHashMap<>();
		for (HourlyDimensionRow row : rows) {
			NameBucket current = buckets.get(row.name());
			long errors = isError(row.outcome()) ? row.requests() : 0;
			if (current == null) {
				buckets.put(row.name(),
						new NameBucket(row.name(), row.requests(), errors, row.inputTokens(), row.outputTokens(),
								row.cacheReadTokens(), row.cacheCreationTokens(), row.hour(), row.durationMs()));
			}
			else {
				buckets.put(row.name(),
						new NameBucket(row.name(), current.requests() + row.requests(), current.errors() + errors,
								current.inputTokens() + row.inputTokens(), current.outputTokens() + row.outputTokens(),
								current.cacheReadTokens() + row.cacheReadTokens(),
								current.cacheCreationTokens() + row.cacheCreationTokens(),
								Math.max(current.lastHour(), row.hour()), current.durationMs() + row.durationMs()));
			}
		}
		List<NameBucket> list = new ArrayList<>(buckets.values());
		list.sort(Comparator.comparingLong(NameBucket::requests).reversed().thenComparing(NameBucket::name));
		return list;
	}

	public static HourlyAggregates.Totals totals(List<HourlyDimensionRow> rows) {
		HourlyAggregates.Totals totals = HourlyAggregates.Totals.ZERO;
		for (HourlyDimensionRow row : rows) {
			totals = totals.plus(new HourlyAggregates.Totals(row.requests(),
					isError(row.outcome()) ? row.requests() : 0, isCut(row.outcome()) ? row.requests() : 0,
					row.inputTokens(), row.outputTokens(), row.cacheReadTokens(), row.cacheCreationTokens()));
		}
		return totals;
	}

	private static boolean isError(String outcome) {
		return "error".equals(outcome) || outcome.startsWith("status_");
	}

	private static boolean isCut(String outcome) {
		return "cut".equals(outcome);
	}

}
