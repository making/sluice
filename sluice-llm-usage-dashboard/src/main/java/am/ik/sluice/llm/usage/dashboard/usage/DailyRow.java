package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One row of the daily aggregate query: the sums of one day, route, API, model and
 * client. {@code day} is the aggregate's UTC {@code YYYY-MM-DD}.
 */
public record DailyRow(String day, String route, String api, String model, String clientId, long requests, long errors,
		long inputTokens, long outputTokens, long cacheReadTokens, long cacheCreationTokens) {

	public long tokens() {
		return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
	}

}
