package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * One outcome's sums over a range, from the detail region: {@code complete}, {@code cut},
 * {@code error}, {@code status_<code>}, {@code no_usage}, {@code encoded},
 * {@code other_type} or {@code abandoned}.
 */
public record OutcomeRow(String outcome, long requests, long inputTokens, long outputTokens, long cacheReadTokens,
		long cacheCreationTokens) {

	public long tokens() {
		return this.inputTokens + this.outputTokens + this.cacheReadTokens + this.cacheCreationTokens;
	}

}
