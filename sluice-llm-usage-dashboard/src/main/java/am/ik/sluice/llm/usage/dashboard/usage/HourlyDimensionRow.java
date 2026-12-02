package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One hour's outcome sums for one route, model or client.
 */
public record HourlyDimensionRow(String name, String outcome, long hour, long requests, long inputTokens,
		long outputTokens, long cacheReadTokens, long cacheCreationTokens) {

	public long tokens() {
		return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
	}

}
