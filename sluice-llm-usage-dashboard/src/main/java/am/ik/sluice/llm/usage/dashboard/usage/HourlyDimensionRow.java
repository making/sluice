package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One hour's outcome sums for one route, model or client. {@code durationMs} sums the
 * group's request durations.
 */
public record HourlyDimensionRow(String name, String outcome, long hour, long requests, long inputTokens,
		long outputTokens, long cacheReadTokens, long cacheCreationTokens, long durationMs) {

	public long tokens() {
		return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
	}

}
