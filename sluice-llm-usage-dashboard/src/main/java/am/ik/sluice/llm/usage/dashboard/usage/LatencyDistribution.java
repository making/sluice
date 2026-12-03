package am.ik.sluice.llm.usage.dashboard.usage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * The window's duration distribution, folded from the one-second buckets: the counts as
 * cumulative bands (one second each under a minute, wider bands past it), and from them
 * the mean, the slowest and the p50 / p95 / p99. A percentile is the middle of the band
 * its cumulative count crosses, so its resolution is the band's.
 */
public final class LatencyDistribution {

	/** One band of the distribution: {@code [fromMs, toMs)}, and the requests in it. */
	public record Band(long fromMs, long toMs, long requests) {
	}

	/** The window's distribution; {@code empty()} when it holds no request. */
	public record Distribution(long requests, long meanMs, long maxMs, long p50Ms, long p95Ms, long p99Ms,
			List<Band> bands) {

		public boolean empty() {
			return this.requests == 0;
		}

	}

	private static final long SECOND = 1_000;

	private static final long MINUTE = 60_000;

	private static final int TAIL_BANDS = 12;

	private LatencyDistribution() {
	}

	public static Distribution of(List<LatencyRow> rows) {
		long requests = rows.stream().mapToLong(LatencyRow::requests).sum();
		if (requests == 0) {
			return new Distribution(0, 0, 0, 0, 0, 0, List.of());
		}
		long duration = rows.stream().mapToLong(LatencyRow::durationMs).sum();
		long max = rows.stream().mapToLong(LatencyRow::maxDurationMs).max().orElse(0);
		long tailWidth = tailWidth(max);
		List<LatencyRow> sorted = rows.stream()
			.filter(row -> row.requests() > 0)
			.sorted(Comparator.comparingLong(LatencyRow::bucketSeconds))
			.toList();
		List<Band> bands = new ArrayList<>(sorted.size());
		for (LatencyRow row : sorted) {
			long start = bandStart(row.bucketSeconds() * SECOND, tailWidth);
			long end = start + bandWidth(start, tailWidth);
			Band last = bands.isEmpty() ? null : bands.get(bands.size() - 1);
			if (last != null && last.fromMs() == start) {
				bands.set(bands.size() - 1, new Band(start, end, last.requests() + row.requests()));
			}
			else {
				bands.add(new Band(start, end, row.requests()));
			}
		}
		return new Distribution(requests, duration / requests, max, percentile(bands, requests, 50),
				percentile(bands, requests, 95), percentile(bands, requests, 99), List.copyOf(bands));
	}

	/**
	 * The bands past a minute widen until the tail is at most {@link #TAIL_BANDS} bands,
	 * so a ten-minute request does not turn the histogram into hundreds of bars.
	 */
	private static long tailWidth(long maxMs) {
		long width = MINUTE;
		while (maxMs > MINUTE + TAIL_BANDS * width) {
			width *= 2;
		}
		return width;
	}

	private static long bandStart(long millis, long tailWidth) {
		if (millis < MINUTE) {
			return millis;
		}
		return MINUTE + (millis - MINUTE) / tailWidth * tailWidth;
	}

	private static long bandWidth(long start, long tailWidth) {
		return start < MINUTE ? SECOND : tailWidth;
	}

	private static long percentile(List<Band> bands, long requests, int percent) {
		long cumulative = 0;
		for (Band band : bands) {
			cumulative += band.requests();
			if (cumulative * 100 >= requests * percent) {
				return (band.fromMs() + band.toMs()) / 2;
			}
		}
		return bands.isEmpty() ? 0 : (bands.get(bands.size() - 1).fromMs() + bands.get(bands.size() - 1).toMs()) / 2;
	}

}
