package am.ik.sluice.llm.usage.dashboard.usage;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Pure aggregation of {@link DailyRow}s: the views group the one range query in Java
 * instead of asking the cluster a query per table.
 */
public final class UsageAggregates {

	private UsageAggregates() {
	}

	/** The sums of a set of rows. */
	public record Totals(long requests, long errors, long inputTokens, long outputTokens, long cacheReadTokens,
			long cacheCreationTokens) {

		public static final Totals ZERO = new Totals(0, 0, 0, 0, 0, 0);

		public Totals plus(Totals other) {
			return new Totals(this.requests + other.requests, this.errors + other.errors,
					this.inputTokens + other.inputTokens, this.outputTokens + other.outputTokens,
					this.cacheReadTokens + other.cacheReadTokens, this.cacheCreationTokens + other.cacheCreationTokens);
		}

		public long tokens() {
			return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
		}

	}

	/** One named group of rows and its sums. */
	public record Bucket(String name, Totals totals) {
	}

	/** One day of the trend, zero-filled for days with no rows. */
	public record DayPoint(LocalDate day, Totals totals) {
	}

	public static Totals totals(Collection<DailyRow> rows) {
		Totals totals = Totals.ZERO;
		for (DailyRow row : rows) {
			totals = totals.plus(of(row));
		}
		return totals;
	}

	public static Totals of(DailyRow row) {
		return new Totals(row.requests(), row.errors(), row.inputTokens(), row.outputTokens(), row.cacheReadTokens(),
				row.cacheCreationTokens());
	}

	/** The rows grouped by a key, in first-seen order. */
	public static Map<String, Totals> by(Collection<DailyRow> rows, Function<DailyRow, String> key) {
		Map<String, Totals> groups = new LinkedHashMap<>();
		for (DailyRow row : rows) {
			groups.merge(key.apply(row), of(row), Totals::plus);
		}
		return groups;
	}

	/** The groups as buckets, most requests first; a tie breaks on the name. */
	public static List<Bucket> ranked(Map<String, Totals> groups, int limit) {
		return ranked(groups).stream().limit(Math.max(0, limit)).toList();
	}

	/** Every group as a bucket, most requests first; a tie breaks on the name. */
	public static List<Bucket> ranked(Map<String, Totals> groups) {
		List<Bucket> buckets = new ArrayList<>(groups.size());
		groups.forEach((name, totals) -> buckets.add(new Bucket(name, totals)));
		buckets.sort(Comparator.comparingLong((Bucket bucket) -> bucket.totals().requests())
			.reversed()
			.thenComparing(Bucket::name));
		return buckets;
	}

	/** The groups as buckets, most tokens first; a tie breaks on the name. */
	public static List<Bucket> rankedByTokens(Map<String, Totals> groups, int limit) {
		List<Bucket> buckets = new ArrayList<>(groups.size());
		groups.forEach((name, totals) -> buckets.add(new Bucket(name, totals)));
		buckets.sort(Comparator.comparingLong((Bucket bucket) -> bucket.totals().tokens())
			.reversed()
			.thenComparing(Bucket::name));
		return buckets.stream().limit(Math.max(0, limit)).toList();
	}

	/** The APIs of a set of rows, most requests first; a tie breaks on the name. */
	public static List<ApiRow> byApi(Collection<DailyRow> rows) {
		Map<String, Long> requests = new LinkedHashMap<>();
		for (DailyRow row : rows) {
			requests.merge(row.api(), row.requests(), Long::sum);
		}
		List<ApiRow> apis = new ArrayList<>(requests.size());
		requests.forEach((api, count) -> apis.add(new ApiRow(api, count)));
		apis.sort(Comparator.comparingLong(ApiRow::requests).reversed().thenComparing(ApiRow::api));
		return apis;
	}

	/** Every day of the range, days without rows carrying zeros. */
	public static List<DayPoint> perDay(Collection<DailyRow> rows, UsageRange range) {
		Map<String, Totals> sums = by(rows, DailyRow::day);
		List<DayPoint> points = new ArrayList<>(range.days().size());
		for (LocalDate day : range.days()) {
			points.add(new DayPoint(day, sums.getOrDefault(day.toString(), Totals.ZERO)));
		}
		return points;
	}

	public static List<DailyRow> where(Collection<DailyRow> rows, Predicate<DailyRow> predicate) {
		return rows.stream().filter(predicate).toList();
	}

	/** The latest UTC day any of the rows names, or null for none. */
	public static @org.jspecify.annotations.Nullable String lastDay(Collection<DailyRow> rows) {
		String last = null;
		for (DailyRow row : rows) {
			if (last == null || row.day().compareTo(last) > 0) {
				last = row.day();
			}
		}
		return last;
	}

}
