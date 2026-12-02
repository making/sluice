package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One detail record, as the recent-requests view shows it.
 *
 * @param startedAt milliseconds since the epoch, when the request head passed
 */
public record RequestRow(long startedAt, String route, String api, String model, String outcome, int status,
		long durationMs, long inputTokens, long outputTokens, long cacheReadTokens, long cacheCreationTokens,
		String path) {

}
