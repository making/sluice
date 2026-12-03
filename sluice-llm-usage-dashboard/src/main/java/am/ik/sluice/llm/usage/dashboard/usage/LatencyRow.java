package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One second's durations from the detail region: {@code bucketSeconds} is
 * {@code duration_ms / 1000}, so the bucket covers that second; {@code durationMs} sums
 * its requests and {@code maxDurationMs} is their slowest.
 */
public record LatencyRow(long bucketSeconds, long requests, long durationMs, long maxDurationMs) {

}
