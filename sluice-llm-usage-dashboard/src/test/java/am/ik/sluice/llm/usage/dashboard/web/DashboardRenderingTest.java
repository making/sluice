package am.ik.sluice.llm.usage.dashboard.web;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import am.ik.sluice.gemfire.GemfireException;
import am.ik.sluice.llm.usage.dashboard.config.LlmUsageProperties;
import am.ik.sluice.llm.usage.dashboard.usage.DailyRow;
import am.ik.sluice.llm.usage.dashboard.usage.Dimension;
import am.ik.sluice.llm.usage.dashboard.usage.HourlyDimensionRow;
import am.ik.sluice.llm.usage.dashboard.usage.HourlyRow;
import am.ik.sluice.llm.usage.dashboard.usage.HourlyWindow;
import am.ik.sluice.llm.usage.dashboard.usage.LatencyRow;
import am.ik.sluice.llm.usage.dashboard.usage.OutcomeRow;
import am.ik.sluice.llm.usage.dashboard.usage.RequestRow;
import am.ik.sluice.llm.usage.dashboard.usage.UsageRange;
import am.ik.sluice.llm.usage.dashboard.usage.UsageReader;
import com.samskivert.mustache.Mustache;
import com.samskivert.mustache.Template;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The view model rendered to HTML: the figures, the tables, the strip chart and the
 * unreachable state, without Spring or a browser.
 */
class DashboardRenderingTest {

	private static final UsageRange RANGE = new UsageRange(LocalDate.of(2026, 11, 26), LocalDate.of(2026, 12, 2),
			UsageRange.Preset.SEVEN_DAYS);

	private static final List<DailyRow> ROWS = List.of(
			new DailyRow("2026-11-30", "r1", "anthropic", "m1", "c1", 10, 1, 100, 200, 300, 400),
			new DailyRow("2026-12-02", "r2", "openai", "m1", "c1", 5, 0, 50, 60, 0, 0));

	private static final List<OutcomeRow> OUTCOMES = List.of(
			new OutcomeRow("complete", 14, 150, 260, 300, 400, 84_000, 12_000),
			new OutcomeRow("cut", 1, 0, 0, 0, 0, 599_919, 599_919));

	private static final Mustache.Compiler COMPILER = Mustache.compiler().withLoader(new Mustache.TemplateLoader() {
		@Override
		public Reader getTemplate(String name) throws Exception {
			String path = "templates/" + name + ".mustache";
			var stream = DashboardRenderingTest.class.getClassLoader().getResourceAsStream(path);
			if (stream == null) {
				throw new IOException("no template " + path);
			}
			return new InputStreamReader(stream, StandardCharsets.UTF_8);
		}
	}).emptyStringIsFalse(true);

	private static String render(String template, Map<String, Object> model) {
		Template compiled = COMPILER.compile(templateReader(template));
		return compiled.execute(model);
	}

	private static Reader templateReader(String template) {
		String path = "templates/" + template + ".mustache";
		var stream = DashboardRenderingTest.class.getClassLoader().getResourceAsStream(path);
		if (stream == null) {
			throw new IllegalStateException("no template " + path);
		}
		return new InputStreamReader(stream, StandardCharsets.UTF_8);
	}

	private static DashboardView view(UsageReader reader, boolean recentRequests) {
		return new DashboardView(reader,
				new LlmUsageProperties(null, "sluice_llm_usage_daily", "sluice_llm_usage", recentRequests, true),
				new ClusterStatus());
	}

	private static Map<String, Object> model(DashboardView view, Object page, String title, String nav,
			boolean recentEnabled) {
		Map<String, Object> model = new HashMap<>();
		model.put("view", page);
		model.put("title", title);
		model.put("refreshUrl", "/?range=7d");
		model.put("navOverview", nav.equals("overview"));
		model.put("navRoutes", nav.equals("routes"));
		model.put("navModels", nav.equals("models"));
		model.put("navClients", nav.equals("clients"));
		model.put("navRequests", nav.equals("requests"));
		model.put("recentEnabled", recentEnabled);
		model.put("navQuery", "range=7d");
		model.put("path", switch (nav) {
			case "routes", "route" -> "/routes";
			case "models", "model" -> "/models";
			case "clients", "client" -> "/clients";
			case "requests" -> "/requests";
			default -> "/";
		});
		model.put("dailyMode", true);
		model.put("hourlyMode", false);
		model.put("dailyQuery", "range=7d");
		model.put("hourlyQuery", "mode=hourly&hours=24");
		model.put("hourlyWindows", List.of());
		model.put("hourlyWindowLabel", "");
		model.put("navTitle", nav.equals("routes") ? "Routes"
				: nav.equals("models") ? "Models" : nav.equals("clients") ? "Clients" : "Overview");
		model.put("status", new ClusterStatus().view());
		model.put("src", (Mustache.Lambda) (fragment, out) -> out.write(fragment.execute()));
		return model;
	}

	@Test
	void overviewShowsTotalsEveryTokenKindAndTheChart() {
		DashboardView view = view(new StubReader(ROWS, List.of(), OUTCOMES, List.of(), List.of(), null), false);
		DashboardView.Overview overview = view.overview(RANGE, "/", null);
		String html = render("dashboard/overview", model(view, overview, "Overview", "overview", false));

		assertThat(html).contains("1,110"); // tokens in the range
		assertThat(html).contains("15"); // requests
		assertThat(html).contains("Cache read");
		assertThat(html).contains("Cache creation");
		assertThat(html).contains("r1").contains("m1");
		assertThat(html).contains("<svg").contains("chart-legend").contains("Top routes by tokens");
		assertThat(html).contains("Outcomes").contains("cut").contains("chart-bars__bar--cut");
		// the outcomes table carries the durations the detail region knows
		assertThat(html).contains("Outcomes with their durations").contains("Mean duration").contains("6.0 s");
		assertThat(html).contains("APIs by requests").contains("anthropic").contains("openai");
		assertThat(html).contains("2026-11-30");
		assertThat(html).contains("href=\"/routes?route&#x3D;r1&amp;range&#x3D;7d\"");
		assertThat(html).doesNotContain("Recent requests"); // nav hidden while off
		assertThat(html).contains("brand__sub\">llm usage</span>");
		assertThat(html).contains("class=\"refresh\" href=\"/?range&#x3D;7d\"");
		// the token legend narrows the chart to its kind
		assertThat(html).contains("href=\"/?range=7d&amp;tokens=input\"");
		// the click swaps the chart in place instead of scrolling back to the top
		assertThat(html).contains("hx-target=\"#token-trend\" hx-select=\"#token-trend\"");
		assertThat(html).contains("<section class=\"strip\" id=\"token-trend\"");

		DashboardView.Overview filtered = view.overview(RANGE, "/", TokenKind.CACHE_READ);
		String filteredHtml = render("dashboard/overview", model(view, filtered, "Overview", "overview", false));
		assertThat(filteredHtml).contains("<text class=\"chart-name\" x=\"60\" y=\"16\">Cache read</text>");
		assertThat(filteredHtml).contains("class=\"chart-legend__item is-current\" href=\"/?range=7d\"");
	}

	@Test
	void aRoutePageShowsItsShareModelsAndClients() {
		DashboardView view = view(new StubReader(ROWS, List.of(), OUTCOMES, List.of(), List.of(), null), false);
		DashboardView.Route route = view.route(RANGE, "/routes", "r1", null);
		String html = render("dashboard/route", model(view, route, "r1", "routes", false));

		assertThat(html).contains("<h1 class=\"page-title\">r1</h1>");
		assertThat(html).contains("66.7%"); // 10 of 15 requests
		assertThat(html).contains("m1").contains("c1");
		assertThat(html).contains("<svg").contains("chart-legend").contains("Token trend");
	}

	@Test
	void theHourlyViewShowsRequestsTokensAndIssues() {
		Instant end = Instant.parse("2026-12-02T12:00:00Z");
		HourlyWindow window = new HourlyWindow(6, end.minusSeconds(6 * 3600), end);
		List<HourlyRow> rows = List.of(
				new HourlyRow(window.toHour(), "complete", "anthropic", 5, 10, 20, 30, 40, 4_500, 2_000),
				new HourlyRow(window.toHour(), "cut", "openai", 1, 0, 0, 0, 0, 599_919, 599_919));
		DashboardView view = view(new StubReader(ROWS, List.of(), OUTCOMES, rows, List.of(), null), false);
		DashboardView.Hourly hourly = view.hourly(window, null, null, null, "/", null);
		Map<String, Object> model = model(view, hourly, "Overview", "overview", false);
		model.put("hourlyMode", true);
		model.put("dailyMode", false);
		model.put("hourlyQuery", "mode=hourly&hours=6");
		String html = render("dashboard/hourly", model);

		assertThat(html).contains("Overview").contains("Last 6 hours").contains("Issues").contains("cut");
		assertThat(html).contains("<svg").contains("Outcomes");
		assertThat(html).contains("APIs by requests").contains("anthropic");
		assertThat(html).contains("href=\"/?mode=hourly&amp;hours=6&amp;tokens=input\"");
		assertThat(html).doesNotContain("name=\"from\"").doesNotContain("class=\"crumb\"");
		// latency: the per-hour trace, the distribution with its percentiles, and the
		// readings that come from the distribution
		assertThat(html).contains("latency-trend").contains("latency-distribution");
		assertThat(html).contains("Mean latency").contains("p95 latency").contains("2.0 s").contains("2.5 s");
		assertThat(html).contains("p50 1.5 s").contains("log time");
		// the outcome breakdown's own rows carry each outcome's mean and slowest
		assertThat(html).contains("Outcomes with their durations").contains("900 ms").contains("9m 59s");
	}

	@Test
	void theHourlyRouteListIsTheDailyTableOverTheWindow() {
		Instant end = Instant.parse("2026-12-02T12:00:00Z");
		HourlyWindow window = new HourlyWindow(6, end.minusSeconds(6 * 3600), end);
		List<HourlyDimensionRow> rows = List.of(
				new HourlyDimensionRow("r1", "complete", window.toHour(), 5, 10, 20, 30, 40, 5_000),
				new HourlyDimensionRow("r1", "cut", window.toHour(), 1, 0, 0, 0, 0, 60_000),
				new HourlyDimensionRow("r2", "complete", window.toHour(), 2, 1, 2, 3, 4, 1_000));
		DashboardView view = view(new StubReader(ROWS, List.of(), OUTCOMES, List.of(), rows, null), false);
		DashboardView.Routes list = view.hourlyRoutes(window);
		Map<String, Object> model = model(view, list, "Routes", "routes", false);
		model.put("hourlyMode", true);
		model.put("dailyMode", false);
		model.put("hourlyQuery", "mode=hourly&hours=6");
		String html = render("dashboard/routes", model);

		// the ledger's columns, not an overview's readings and outcomes; the window's
		// last activity gives way to the two duration columns
		assertThat(html).contains("Routes").contains("r1").contains("r2");
		assertThat(html).contains("Error rate").contains("Share").doesNotContain("Last activity");
		// the hourly lists read the detail region, so they carry the mean and the rate
		assertThat(html).contains("Latency").contains("Output/s").contains("10.8 s").contains("0.3/s");
		assertThat(html).contains("href=\"/routes?route&#x3D;r1&amp;mode&#x3D;hourly&amp;hours&#x3D;6\"");
		assertThat(html).doesNotContain("Outcomes").doesNotContain("reading--hero");

		// the route's own page: the hourly overview narrowed to it
		DashboardView detail = view(new StubReader(ROWS, List.of(), OUTCOMES,
				List.of(new HourlyRow(window.toHour(), "complete", "anthropic", 5, 10, 20, 30, 40, 4_500, 2_000)), rows,
				null), false);
		DashboardView.Hourly route = detail.hourly(window, "r1", null, null, "/routes", null);
		Map<String, Object> routeModel = model(detail, route, "r1", "routes", false);
		routeModel.put("hourlyMode", true);
		routeModel.put("dailyMode", false);
		routeModel.put("hourlyQuery", "mode=hourly&hours=6");
		String routeHtml = render("dashboard/hourly", routeModel);
		assertThat(routeHtml).contains("<h1 class=\"page-title\">r1</h1>");
		assertThat(routeHtml).contains("class=\"crumb\""); // back to the list, as daily
		assertThat(routeHtml).contains("reading--hero").contains("Outcomes");
		assertThat(routeHtml).doesNotContain("class=\"filters\""); // no filters anywhere
		assertThat(routeHtml).contains("<text class=\"chart-name\" x=\"60\" y=\"16\">r1</text>");
	}

	@Test
	void theClusterStatusFragmentShowsUpAndDown() {
		ClusterStatus status = new ClusterStatus();
		status.up();
		assertThat(render("dashboard/status", Map.of("status", status.view()))).contains("Cluster reachable")
			.contains("cluster-state--up");

		status.down("no servers: nothing answered");
		assertThat(render("dashboard/status", Map.of("status", status.view()))).contains("The cluster is unreachable")
			.contains("no servers: nothing answered")
			.contains("Retry");
	}

	@Test
	void anEmptyRangeSaysSoWithoutCharts() {
		DashboardView view = view(new StubReader(List.of(), List.of(), List.of(), List.of(), List.of(), null), false);
		String html = render("dashboard/overview",
				model(view, view.overview(RANGE, "/", null), "Overview", "overview", false));

		assertThat(html).contains("No requests in this range");
		assertThat(html).doesNotContain("<svg").doesNotContain("Top routes by tokens");
	}

	@Test
	void anUnreachableClusterIsItsOwnStateWithTheNavigationIntact() {
		DashboardView view = view(new StubReader(List.of(), List.of(), List.of(), List.of(), List.of(),
				new GemfireException("no servers: nothing answered")), false);
		DashboardView.Overview overview = view.overview(RANGE, "/", null);
		String html = render("dashboard/overview", model(view, overview, "Overview", "overview", false));

		assertThat(html).contains("The cluster is unreachable");
		assertThat(html).contains("no servers: nothing answered");
		assertThat(html).contains("href=\"/routes?range&#x3D;7d\"");
		assertThat(html).doesNotContain("<svg");
	}

	@Test
	void theRecentViewIsOffUnlessEnabledAndShowsTheNewestWhenOn() {
		DashboardView off = view(new StubReader(ROWS, List.of(), OUTCOMES, List.of(), List.of(), null), false);
		String offHtml = render("dashboard/requests",
				model(off, off.requests(RANGE, "/requests", null, null, null), "Recent requests", "requests", false));
		assertThat(offHtml).contains("The recent-requests view is off");

		RequestRow request = new RequestRow(1796207951476L, "r1", "anthropic", "m1", "complete", 200, 1234, 5, 6, 7, 8,
				"/v1/messages");
		DashboardView on = view(new StubReader(ROWS, List.of(request), OUTCOMES, List.of(), List.of(), null), true);
		String onHtml = render("dashboard/requests",
				model(on, on.requests(RANGE, "/requests", null, null, null), "Recent requests", "requests", true));
		assertThat(onHtml).contains("/v1/messages").contains("complete").contains("1.2 s");
		assertThat(onHtml).contains("name=\"route\"").contains("name=\"model\"").contains("name=\"outcome\"");
	}

	@Test
	void rangeParsingFallsBackAndKeepsUtcDays() {
		LocalDate today = LocalDate.of(2026, 12, 2);
		assertThat(UsageRange.parse("30d", null, null, today).from()).isEqualTo(LocalDate.of(2026, 11, 3));
		assertThat(UsageRange.parse("today", null, null, today).from()).isEqualTo(today);
		UsageRange custom = UsageRange.parse("custom", "2026-11-01", "2026-11-03", today);
		assertThat(custom.from()).isEqualTo(LocalDate.of(2026, 11, 1));
		assertThat(custom.to()).isEqualTo(LocalDate.of(2026, 11, 3));
		assertThat(custom.query()).isEqualTo("range=custom&from=2026-11-01&to=2026-11-03");
		assertThat(UsageRange.parse("custom", "nope", "nope", today).preset()).isEqualTo(UsageRange.Preset.SEVEN_DAYS);
	}

	private record StubReader(List<DailyRow> rows, List<RequestRow> recentRows, List<OutcomeRow> outcomeRows,
			List<HourlyRow> hourlyRows, List<HourlyDimensionRow> hourlyByRows,
			@Nullable GemfireException failure) implements UsageReader {

		@Override
		public List<DailyRow> daily(UsageRange range) throws GemfireException {
			if (this.failure != null) {
				throw this.failure;
			}
			return this.rows;
		}

		@Override
		public List<RequestRow> recent(UsageRange range, @Nullable String route, @Nullable String model,
				@Nullable String outcome) {
			return this.recentRows;
		}

		@Override
		public List<OutcomeRow> outcomes(UsageRange range, @Nullable String route, @Nullable String model,
				@Nullable String client) {
			return this.outcomeRows;
		}

		@Override
		public List<HourlyRow> hourly(HourlyWindow window, @Nullable String route, @Nullable String model,
				@Nullable String client) {
			return this.hourlyRows;
		}

		@Override
		public List<HourlyDimensionRow> hourlyBy(HourlyWindow window, Dimension dimension) {
			return this.hourlyByRows;
		}

		@Override
		public List<LatencyRow> latency(HourlyWindow window, @Nullable String route, @Nullable String model,
				@Nullable String client) throws GemfireException {
			if (this.failure != null) {
				throw this.failure;
			}
			return List.of(new LatencyRow(1, 3, 4_500, 2_400), new LatencyRow(2, 3, 7_500, 2_999));
		}

	}

}
