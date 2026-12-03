package am.ik.sluice.llm.usage.dashboard.usage;

import java.util.ArrayList;
import java.util.List;

import am.ik.sluice.gemfire.GemfireCluster;
import am.ik.sluice.gemfire.GemfireException;
import am.ik.sluice.gemfire.v1.proto.QueryValue;
import org.jspecify.annotations.Nullable;

/**
 * The queries against the cluster, decoded by column position: the field names are absent
 * from an answer with no rows, and the select list is fixed here anyway.
 */
public final class GemfireUsageReader implements UsageReader {

	/**
	 * The recent-requests page size; the query asks for one more to show there are more.
	 */
	public static final int PAGE_SIZE = 50;

	private final GemfireCluster cluster;

	private final String dailyRegion;

	private final String detailRegion;

	public GemfireUsageReader(GemfireCluster cluster, String dailyRegion, String detailRegion) {
		this.cluster = cluster;
		this.dailyRegion = dailyRegion;
		this.detailRegion = detailRegion;
	}

	@Override
	public List<DailyRow> daily(UsageRange range) throws GemfireException {
		GemfireCluster.QueryRows rows = this.cluster.query(UsageQueries.daily(this.dailyRegion),
				UsageQueries.rangeParameters(range));
		List<DailyRow> daily = new ArrayList<>(rows.rows().size());
		for (List<QueryValue> row : rows.rows()) {
			if (row.size() < 11) {
				throw new GemfireException("the daily answer has " + row.size() + " columns, expected 11");
			}
			daily.add(new DailyRow(string(row.get(0)), string(row.get(1)), string(row.get(2)), string(row.get(3)),
					string(row.get(4)), number(row.get(5)), number(row.get(6)), number(row.get(7)), number(row.get(8)),
					number(row.get(9)), number(row.get(10))));
		}
		return daily;
	}

	@Override
	public List<RequestRow> recent(UsageRange range, @Nullable String route, @Nullable String model,
			@Nullable String outcome) throws GemfireException {
		boolean byRoute = present(route);
		boolean byModel = present(model);
		boolean byOutcome = present(outcome);
		GemfireCluster.QueryRows rows = this.cluster
			.query(UsageQueries.recent(this.detailRegion, byRoute, byModel, byOutcome), UsageQueries
				.recentParameters(range, byRoute ? route : null, byModel ? model : null, byOutcome ? outcome : null));
		List<RequestRow> requests = new ArrayList<>(rows.rows().size());
		for (List<QueryValue> row : rows.rows()) {
			if (row.size() < 12) {
				throw new GemfireException("the recent answer has " + row.size() + " columns, expected 12");
			}
			requests.add(new RequestRow(number(row.get(0)), string(row.get(1)), string(row.get(2)), string(row.get(3)),
					string(row.get(4)), (int) number(row.get(5)), number(row.get(6)), number(row.get(7)),
					number(row.get(8)), number(row.get(9)), number(row.get(10)), string(row.get(11))));
		}
		return requests;
	}

	@Override
	public List<OutcomeRow> outcomes(UsageRange range, @Nullable String route, @Nullable String model,
			@Nullable String client) throws GemfireException {
		boolean byRoute = present(route);
		boolean byModel = present(model);
		boolean byClient = present(client);
		GemfireCluster.QueryRows rows = this.cluster.query(
				UsageQueries.outcomes(this.detailRegion, byRoute ? route : null, byModel ? model : null,
						byClient ? client : null),
				UsageQueries.outcomeParameters(range, byRoute ? route : null, byModel ? model : null,
						byClient ? client : null));
		List<OutcomeRow> outcomes = new ArrayList<>(rows.rows().size());
		for (List<QueryValue> row : rows.rows()) {
			if (row.size() < 8) {
				throw new GemfireException("the outcome answer has " + row.size() + " columns, expected 8");
			}
			outcomes.add(new OutcomeRow(string(row.get(0)), number(row.get(1)), number(row.get(2)), number(row.get(3)),
					number(row.get(4)), number(row.get(5)), number(row.get(6)), number(row.get(7))));
		}
		return outcomes;
	}

	@Override
	public List<HourlyRow> hourly(HourlyWindow window, @Nullable String route, @Nullable String model,
			@Nullable String client) throws GemfireException {
		boolean byRoute = present(route);
		boolean byModel = present(model);
		boolean byClient = present(client);
		GemfireCluster.QueryRows rows = this.cluster.query(
				UsageQueries.hourly(this.detailRegion, byRoute ? route : null, byModel ? model : null,
						byClient ? client : null),
				UsageQueries.hourlyParameters(window, byRoute ? route : null, byModel ? model : null,
						byClient ? client : null));
		List<HourlyRow> hourly = new ArrayList<>(rows.rows().size());
		for (List<QueryValue> row : rows.rows()) {
			if (row.size() < 10) {
				throw new GemfireException("the hourly answer has " + row.size() + " columns, expected 10");
			}
			hourly.add(new HourlyRow(number(row.get(0)), string(row.get(1)), string(row.get(2)), number(row.get(3)),
					number(row.get(4)), number(row.get(5)), number(row.get(6)), number(row.get(7)), number(row.get(8)),
					number(row.get(9))));
		}
		return hourly;
	}

	@Override
	public List<HourlyDimensionRow> hourlyBy(HourlyWindow window, Dimension dimension) throws GemfireException {
		GemfireCluster.QueryRows rows = this.cluster.query(UsageQueries.hourlyBy(this.detailRegion, dimension),
				UsageQueries.hourlyParameters(window));
		List<HourlyDimensionRow> hourly = new ArrayList<>(rows.rows().size());
		for (List<QueryValue> row : rows.rows()) {
			if (row.size() < 9) {
				throw new GemfireException(
						"the hourly-by-" + dimension.field() + " answer has " + row.size() + " columns, expected 9");
			}
			hourly.add(new HourlyDimensionRow(string(row.get(0)), string(row.get(1)), number(row.get(2)),
					number(row.get(3)), number(row.get(4)), number(row.get(5)), number(row.get(6)), number(row.get(7)),
					number(row.get(8))));
		}
		return hourly;
	}

	@Override
	public List<LatencyRow> latency(HourlyWindow window, @Nullable String route, @Nullable String model,
			@Nullable String client) throws GemfireException {
		boolean byRoute = present(route);
		boolean byModel = present(model);
		boolean byClient = present(client);
		GemfireCluster.QueryRows rows = this.cluster.query(
				UsageQueries.latency(this.detailRegion, byRoute ? route : null, byModel ? model : null,
						byClient ? client : null),
				UsageQueries.hourlyParameters(window, byRoute ? route : null, byModel ? model : null,
						byClient ? client : null));
		List<LatencyRow> latency = new ArrayList<>(rows.rows().size());
		for (List<QueryValue> row : rows.rows()) {
			if (row.size() < 4) {
				throw new GemfireException("the latency answer has " + row.size() + " columns, expected 4");
			}
			latency.add(new LatencyRow(number(row.get(0)), number(row.get(1)), number(row.get(2)), number(row.get(3))));
		}
		return latency;
	}

	private static boolean present(@Nullable String value) {
		return value != null && !value.isBlank();
	}

	private static String string(QueryValue value) {
		return value.getValueValueCase() == QueryValue.ValueValueCase.STRING ? value.getString() : "";
	}

	/**
	 * A clustered aggregate comes back as {@code int32} while it fits and {@code int64}
	 * past that; the case decides, never {@code getInt64()} blindly.
	 */
	private static long number(QueryValue value) throws GemfireException {
		return switch (value.getValueValueCase()) {
			case INT32 -> value.getInt32();
			case INT64 -> value.getInt64();
			case VALUEVALUE_NOT_SET -> 0;
			default -> throw new GemfireException("an aggregate is " + value.getValueValueCase() + ", not an integer");
		};
	}

}
