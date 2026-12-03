package am.ik.sluice.client.usage;

/**
 * One request of an LLM API the {@code llm-usage} filter saw the response of: the detail
 * a sink stores. No prompts, no API keys.
 *
 * @param clientId this client's identity, the same it sends on its tunnel streams
 * @param requestId {@code X-Request-Id} of the request, else a UUID per exchange
 * @param startedAt when the request head passed, in milliseconds since the epoch
 * @param endedAt when the response ended, in milliseconds since the epoch
 * @param durationMs {@code endedAt - startedAt}
 * @param route the route's key, or the host the request carried when the route is a
 * {@code host-pattern}
 * @param api {@code openai} or {@code anthropic}
 * @param model the raw model string a response reported; empty when none did
 * @param stream whether the response was server-sent events
 * @param outcome {@code complete}, {@code cut}, {@code no_usage}, {@code error},
 * {@code status_<code>}, {@code encoded}, {@code other_type} or {@code abandoned}
 * @param status the response's status code; 0 when no response head was offered
 * @param path the request's path
 * @param credential an optional salted hash of the API key; empty when none
 */
public record LlmUsageRecord(String clientId, String requestId, long startedAt, long endedAt, long durationMs,
		String route, String api, String model, boolean stream, String outcome, int status, String path,
		long inputTokens, long outputTokens, long cacheReadTokens, long cacheCreationTokens, String credential) {

}
