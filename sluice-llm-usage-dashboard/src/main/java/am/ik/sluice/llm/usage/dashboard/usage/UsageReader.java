package am.ik.sluice.llm.usage.dashboard.usage;

import java.util.List;

import org.jspecify.annotations.Nullable;

import am.ik.sluice.gemfire.GemfireException;

/**
 * What the views read: the range's daily aggregates, and optionally the newest detail
 * records. Implementations only query.
 */
public interface UsageReader {

	/** The range's aggregates, one row per day, route, API, model and client. */
	List<DailyRow> daily(UsageRange range) throws GemfireException;

	/**
	 * The newest detail records of the range, one page; an empty filter is no filter.
	 */
	List<RequestRow> recent(UsageRange range, @Nullable String route, @Nullable String model, @Nullable String outcome)
			throws GemfireException;

	/**
	 * The range's outcomes from the detail region, optionally narrowed to a route, model
	 * or client; an empty filter is no filter.
	 */
	List<OutcomeRow> outcomes(UsageRange range, @Nullable String route, @Nullable String model, @Nullable String client)
			throws GemfireException;

	/**
	 * The window's hours and outcomes from the detail region, optionally narrowed to a
	 * route, model or client.
	 */
	List<HourlyRow> hourly(HourlyWindow window, @Nullable String route, @Nullable String model, @Nullable String client)
			throws GemfireException;

	/** The window's hours and outcomes per route, model or client. */
	List<HourlyDimensionRow> hourlyBy(HourlyWindow window, Dimension dimension) throws GemfireException;

	/**
	 * The window's durations in one-second buckets, optionally narrowed to a route, model
	 * or client.
	 */
	List<LatencyRow> latency(HourlyWindow window, @Nullable String route, @Nullable String model,
			@Nullable String client) throws GemfireException;

}
