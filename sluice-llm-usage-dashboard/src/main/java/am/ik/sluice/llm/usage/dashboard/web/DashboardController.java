package am.ik.sluice.llm.usage.dashboard.web;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import am.ik.sluice.llm.usage.dashboard.config.LlmUsageProperties;
import am.ik.sluice.llm.usage.dashboard.usage.HourlyWindow;
import am.ik.sluice.llm.usage.dashboard.usage.UsageRange;
import jakarta.servlet.http.HttpServletRequest;
import org.jspecify.annotations.Nullable;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;

/**
 * The read-only pages. Every tab has a daily and an hourly form: daily reads the daily
 * aggregates over a UTC day range, hourly reads the detail region over a recent window.
 * Nothing here writes, and a bad range or window falls back to the default instead of
 * failing.
 */
@Controller
class DashboardController {

	private final DashboardView view;

	private final LlmUsageProperties properties;

	private final ClusterStatus status;

	DashboardController(DashboardView view, LlmUsageProperties properties, ClusterStatus status) {
		this.view = view;
		this.properties = properties;
		this.status = status;
	}

	/**
	 * The masthead's status chip; it never waits on the cluster (the last outcome is
	 * cached).
	 */
	@GetMapping("/status")
	String status(Model model) {
		model.addAttribute("status", this.status.view());
		return "dashboard/status";
	}

	@GetMapping("/")
	String overview(@RequestParam(defaultValue = "7d") String range, @RequestParam(required = false) String from,
			@RequestParam(required = false) String to, @RequestParam(defaultValue = "daily") String mode,
			@RequestParam(defaultValue = "24") String hours, @RequestParam(required = false) String tokens,
			HttpServletRequest request, Model model) {
		TokenKind token = TokenKind.parse(tokens);
		model.addAttribute("refreshUrl", currentUrl(request));
		if (hourly(mode)) {
			HourlyWindow window = HourlyWindow.parse(hours, Instant.now());
			model.addAttribute("view", this.view.hourly(window, null, null, null, "/", token));
			return pageHourly(model, "Overview", "overview", "/", window, null, null, null, "dashboard/hourly");
		}
		UsageRange parsed = range(range, from, to);
		model.addAttribute("view", this.view.overview(parsed, "/", token));
		return page(model, "overview", "overview", "Overview", parsed, "/");
	}

	@GetMapping("/routes")
	String routes(@RequestParam(defaultValue = "7d") String range, @RequestParam(required = false) String from,
			@RequestParam(required = false) String to, @RequestParam(required = false) String route,
			@RequestParam(defaultValue = "daily") String mode, @RequestParam(defaultValue = "24") String hours,
			@RequestParam(required = false) String tokens, HttpServletRequest request, Model model) {
		TokenKind token = TokenKind.parse(tokens);
		model.addAttribute("refreshUrl", currentUrl(request));
		if (hourly(mode)) {
			HourlyWindow window = HourlyWindow.parse(hours, Instant.now());
			if (route != null && !route.isBlank()) {
				String name = route.strip();
				model.addAttribute("view", this.view.hourly(window, name, null, null, "/routes", token));
				return pageHourly(model, name, "routes", "/routes", window, name, null, null, "dashboard/hourly");
			}
			model.addAttribute("view", this.view.hourlyRoutes(window));
			return pageHourly(model, "Routes", "routes", "/routes", window, null, null, null, "dashboard/routes");
		}
		UsageRange parsed = range(range, from, to);
		if (route != null && !route.isBlank()) {
			model.addAttribute("view", this.view.route(parsed, "/routes", route.strip(), token));
			return page(model, "routes", "route", route.strip(), parsed, "/routes");
		}
		model.addAttribute("view", this.view.routes(parsed, "/routes"));
		return page(model, "routes", "routes", "Routes", parsed, "/routes");
	}

	@GetMapping("/models")
	String models(@RequestParam(defaultValue = "7d") String range, @RequestParam(required = false) String from,
			@RequestParam(required = false) String to, @RequestParam(name = "model", required = false) String modelName,
			@RequestParam(defaultValue = "daily") String mode, @RequestParam(defaultValue = "24") String hours,
			@RequestParam(required = false) String tokens, HttpServletRequest request, Model model) {
		TokenKind token = TokenKind.parse(tokens);
		model.addAttribute("refreshUrl", currentUrl(request));
		if (hourly(mode)) {
			HourlyWindow window = HourlyWindow.parse(hours, Instant.now());
			if (modelName != null && !modelName.isBlank()) {
				String name = modelName.strip();
				model.addAttribute("view", this.view.hourly(window, null, name, null, "/models", token));
				return pageHourly(model, name, "models", "/models", window, null, name, null, "dashboard/hourly");
			}
			model.addAttribute("view", this.view.hourlyModels(window));
			return pageHourly(model, "Models", "models", "/models", window, null, null, null, "dashboard/models");
		}
		UsageRange parsed = range(range, from, to);
		if (modelName != null && !modelName.isBlank()) {
			model.addAttribute("view", this.view.model(parsed, "/models", modelName.strip(), token));
			return page(model, "models", "model", modelName.strip(), parsed, "/models");
		}
		model.addAttribute("view", this.view.models(parsed, "/models"));
		return page(model, "models", "models", "Models", parsed, "/models");
	}

	@GetMapping("/clients")
	String clients(@RequestParam(defaultValue = "7d") String range, @RequestParam(required = false) String from,
			@RequestParam(required = false) String to, @RequestParam(required = false) String client,
			@RequestParam(defaultValue = "daily") String mode, @RequestParam(defaultValue = "24") String hours,
			@RequestParam(required = false) String tokens, HttpServletRequest request, Model model) {
		TokenKind token = TokenKind.parse(tokens);
		model.addAttribute("refreshUrl", currentUrl(request));
		if (hourly(mode)) {
			HourlyWindow window = HourlyWindow.parse(hours, Instant.now());
			if (client != null && !client.isBlank()) {
				String name = client.strip();
				model.addAttribute("view", this.view.hourly(window, null, null, name, "/clients", token));
				return pageHourly(model, name, "clients", "/clients", window, null, null, name, "dashboard/hourly");
			}
			model.addAttribute("view", this.view.hourlyClients(window));
			return pageHourly(model, "Clients", "clients", "/clients", window, null, null, null, "dashboard/clients");
		}
		UsageRange parsed = range(range, from, to);
		if (client != null && !client.isBlank()) {
			model.addAttribute("view", this.view.client(parsed, "/clients", client.strip(), token));
			return page(model, "clients", "client", client.strip(), parsed, "/clients");
		}
		model.addAttribute("view", this.view.clients(parsed, "/clients"));
		return page(model, "clients", "clients", "Clients", parsed, "/clients");
	}

	@GetMapping("/requests")
	String requests(@RequestParam(defaultValue = "7d") String range, @RequestParam(required = false) String from,
			@RequestParam(required = false) String to, @RequestParam(required = false) String route,
			@RequestParam(name = "model", required = false) String modelName,
			@RequestParam(required = false) String outcome, HttpServletRequest request, Model model) {
		model.addAttribute("refreshUrl", currentUrl(request));
		UsageRange parsed = range(range, from, to);
		model.addAttribute("view", this.view.requests(parsed, "/requests", route, modelName, outcome));
		return page(model, "requests", "requests", "Recent requests", parsed, "/requests");
	}

	/** This request's own URL, the refresh button's target. */
	private static String currentUrl(HttpServletRequest request) {
		String query = request.getQueryString();
		return request.getRequestURI() + (query == null || query.isEmpty() ? "" : "?" + query);
	}

	private static boolean hourly(String mode) {
		return "hourly".equalsIgnoreCase(mode);
	}

	private static UsageRange range(String range, @Nullable String from, @Nullable String to) {
		return UsageRange.parse(range, from, to, DashboardView.today());
	}

	private String page(Model model, String nav, String template, String title, UsageRange range, String path) {
		this.navigation(model, nav, title, path);
		model.addAttribute("mode", "daily");
		model.addAttribute("dailyMode", true);
		model.addAttribute("hourlyMode", false);
		model.addAttribute("navQuery", range.query());
		model.addAttribute("dailyQuery", range.query());
		model.addAttribute("hourlyQuery", "mode=hourly&hours=24");
		model.addAttribute("hourlyWindows", List.of());
		model.addAttribute("hourlyWindowLabel", "");
		return "dashboard/" + template;
	}

	private String pageHourly(Model model, String title, String nav, String path, HourlyWindow window,
			@Nullable String route, @Nullable String modelName, @Nullable String client, String template) {
		this.navigation(model, nav, title, path);
		model.addAttribute("mode", "hourly");
		model.addAttribute("dailyMode", false);
		model.addAttribute("hourlyMode", true);
		model.addAttribute("navQuery", "mode=hourly&hours=" + window.hoursValue());
		model.addAttribute("dailyQuery", "range=7d");
		model.addAttribute("hourlyQuery", "mode=hourly&hours=" + window.hoursValue());
		model.addAttribute("hourlyWindows", windows(window, path, route, modelName, client));
		model.addAttribute("hourlyWindowLabel", window.label());
		return template;
	}

	private void navigation(Model model, String nav, String title, String path) {
		model.addAttribute("title", title);
		model.addAttribute("path", path);
		// the page's own query has just run: the masthead shows its outcome without
		// waiting for the next status poll
		model.addAttribute("status", this.status.view());
		model.addAttribute("navOverview", nav.equals("overview"));
		model.addAttribute("navRoutes", nav.equals("routes"));
		model.addAttribute("navModels", nav.equals("models"));
		model.addAttribute("navClients", nav.equals("clients"));
		model.addAttribute("navRequests", nav.equals("requests"));
		model.addAttribute("recentEnabled", this.properties.recentRequests());
		model.addAttribute("navTitle", switch (nav) {
			case "routes" -> "Routes";
			case "models" -> "Models";
			case "clients" -> "Clients";
			default -> "Overview";
		});
	}

	private static List<DashboardView.WindowOption> windows(HourlyWindow window, String path, @Nullable String route,
			@Nullable String model, @Nullable String client) {
		List<DashboardView.WindowOption> windows = new ArrayList<>();
		for (int hours : HourlyWindow.PRESETS) {
			String label = hours == 168 ? "7 days" : hours + " hours";
			windows.add(new DashboardView.WindowOption(Integer.toString(hours), label,
					path + "?mode=hourly&hours=" + hours + filters(route, model, client), hours == window.hours()));
		}
		return windows;
	}

	private static String filters(@Nullable String route, @Nullable String model, @Nullable String client) {
		StringBuilder query = new StringBuilder();
		if (route != null && !route.isBlank()) {
			query.append("&route=").append(URLEncoder.encode(route, StandardCharsets.UTF_8));
		}
		if (model != null && !model.isBlank()) {
			query.append("&model=").append(URLEncoder.encode(model, StandardCharsets.UTF_8));
		}
		if (client != null && !client.isBlank()) {
			query.append("&client=").append(URLEncoder.encode(client, StandardCharsets.UTF_8));
		}
		return query.toString();
	}

}
