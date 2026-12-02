package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One hour's outcome sums from the detail region; {@code hour} is epoch hours
 * ({@code started_at / 3600000}).
 */
public record HourlyRow(long hour, String outcome, String api, long requests, long inputTokens, long outputTokens,
		long cacheReadTokens, long cacheCreationTokens) {

	public long tokens() {
		return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
	}

}
