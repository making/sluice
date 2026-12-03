package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One outcome's sums over a range, from the detail region: {@code complete}, {@code cut},
 * {@code error}, {@code status_<code>}, {@code no_usage}, {@code encoded},
 * {@code other_type} or {@code abandoned}. {@code durationMs} is the outcome's total (its
 * mean is that over its requests); {@code maxDurationMs} is its slowest request.
 */
public record OutcomeRow(String outcome, long requests, long inputTokens, long outputTokens, long cacheReadTokens,
		long cacheCreationTokens, long durationMs, long maxDurationMs) {

	public long tokens() {
		return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
	}

	public long meanDurationMs() {
		return this.requests == 0 ? 0 : this.durationMs / this.requests;
	}

}
