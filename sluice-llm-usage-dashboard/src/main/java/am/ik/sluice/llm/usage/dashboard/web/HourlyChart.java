package am.ik.sluice.llm.usage.dashboard.web;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import am.ik.sluice.llm.usage.dashboard.usage.HourlyAggregates.Hour;
import am.ik.sluice.llm.usage.dashboard.usage.HourlyWindow;
import am.ik.sluice.llm.usage.dashboard.usage.Numbers;
import org.jspecify.annotations.Nullable;

/**
 * The hourly view's charts: requests per hour (with the errors and cuts in a strip
 * beneath) and the four token kinds stacked per hour. Labels are local time; the window
 * itself is epoch hours.
 */
final class HourlyChart {

	private static final int WIDTH = 760;

	private static final int LEFT = 60;

	private static final int RIGHT = 736;

	private static final int TOP = 30;

	private static final int GAP = 2;

	private HourlyChart() {
	}

	static String requests(HourlyWindow window, List<Hour> hours) {
		return requests(window, hours, "Requests");
	}

	/** One route's (or model's, or client's) hours under its own name. */
	static String requests(HourlyWindow window, List<Hour> hours, String name) {
		String id = "hourly-requests-" + name.replaceAll("[^A-Za-z0-9]+", "-");
		long maxRequests = hours.stream().mapToLong(Hour::requests).max().orElse(0);
		long maxIssues = hours.stream().mapToLong(hour -> hour.errors() + hour.cut()).max().orElse(0);
		long ceiling = StripChart.ceiling(maxRequests);
		long issueCeiling = StripChart.ceiling(maxIssues);
		boolean issues = maxIssues > 0;
		int bottom = 190;
		int labels = bottom + 28;
		int issueTop = labels + 24;
		int issueBottom = issueTop + 24;
		int height = issues ? issueBottom + 10 : labels + 10;
		StringBuilder svg = new StringBuilder(6144);
		svg.append("<svg class=\"chart\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(height)
			.append("\" role=\"img\" aria-labelledby=\"")
			.append(id)
			.append("\" preserveAspectRatio=\"xMidYMid meet\">")
			.append("<title id=\"")
			.append(id)
			.append("\">Requests per hour, ")
			.append(name.replace("&", "&amp;").replace("<", "&lt;"))
			.append(", ")
			.append(window.label())
			.append(", local time</title>")
			.append("<desc>Requests per hour as a trace; errors and cuts per hour as stacked ticks beneath.</desc>");
		svg.append("<defs><linearGradient id=\"")
			.append(id)
			.append("-fill\" x1=\"0\" y1=\"0\" x2=\"0\" y2=\"1\">")
			.append("<stop offset=\"0\" class=\"chart-area-top\"/><stop offset=\"1\" class=\"chart-area-bottom\"/>")
			.append("</linearGradient></defs>");
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"16\">")
			.append(name.replace("&", "&amp;").replace("<", "&lt;"))
			.append("</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"16\" text-anchor=\"end\">per hour, local time</text>");
		axis(svg, ceiling, bottom, "Requests");
		appendGrid(svg, hours.size(), bottom);
		appendTrace(svg, hours, ceiling, bottom, id + "-fill");
		appendDots(svg, hours, ceiling, bottom);
		appendLatest(svg, hours, ceiling, bottom);
		appendHits(svg, hours, bottom, issues ? issueBottom : labels);
		appendLabels(svg, hours, labels);
		if (issues) {
			appendIssues(svg, hours, issueCeiling, issueTop, issueBottom);
		}
		svg.append("</svg>");
		return svg.toString() + table(hours);
	}

	static String tokens(HourlyWindow window, List<Hour> hours, @Nullable TokenKind selected, String baseQuery) {
		long max = hours.stream()
			.mapToLong(hour -> selected == null ? hour.tokens() : selected.value(hour))
			.max()
			.orElse(0);
		long ceiling = StripChart.ceiling(max);
		int bottom = 214;
		int labels = bottom + 28;
		StringBuilder html = new StringBuilder(6144);
		html.append("<div class=\"chart-legend\">").append(legend(baseQuery, selected)).append("</div>");
		StringBuilder svg = new StringBuilder(6144);
		svg.append("<svg class=\"chart\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(labels + 26)
			.append("\" role=\"img\" aria-labelledby=\"hourly-tokens-title\" preserveAspectRatio=\"xMidYMid meet\">")
			.append("<title id=\"hourly-tokens-title\">")
			.append(selected == null ? "Tokens per hour, " : selected.label() + " tokens per hour, ")
			.append(window.label())
			.append(", local time</title>")
			.append("<desc>")
			.append(selected == null ? "Stacked hourly bars: input, output, cache read and cache creation."
					: selected.label() + " tokens per hour as bars.")
			.append("</desc>");
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"16\">")
			.append(selected == null ? "Tokens" : selected.label())
			.append("</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"16\" text-anchor=\"end\">per hour, local time</text>");
		axis(svg, ceiling, bottom, "Tokens");
		svg.append("<line class=\"chart-baseline\" x1=\"")
			.append(LEFT)
			.append("\" y1=\"")
			.append(bottom)
			.append("\" x2=\"")
			.append(RIGHT)
			.append("\" y2=\"")
			.append(bottom)
			.append("\"/>");
		int n = hours.size();
		double slot = n == 0 ? 0 : (double) (RIGHT - LEFT) / n;
		int width = n == 1 ? 40 : (int) Math.max(1, Math.min(24, Math.round(slot * 0.62)));
		appendGrid(svg, n, bottom);
		for (int i = 0; i < n; i++) {
			int x = (int) Math.round(LEFT + slot * (i + 0.5) - width / 2.0);
			appendBar(svg, x, width, hours.get(i), ceiling, bottom, selected);
			Hour hour = hours.get(i);
			svg.append("<rect class=\"chart-hit\" x=\"")
				.append((int) Math.round(LEFT + slot * i))
				.append("\" y=\"")
				.append(TOP)
				.append("\" width=\"")
				.append((int) Math.round(slot))
				.append("\" height=\"")
				.append(bottom - TOP)
				.append("\"><title>")
				.append(local(hour.hour(), n))
				.append(selected == null ? ": input " : ": ");
			if (selected == null) {
				svg.append(Numbers.count(hour.inputTokens()))
					.append(", output ")
					.append(Numbers.count(hour.outputTokens()))
					.append(", cache read ")
					.append(Numbers.count(hour.cacheReadTokens()))
					.append(", cache creation ")
					.append(Numbers.count(hour.cacheCreationTokens()))
					.append(" (")
					.append(Numbers.count(hour.tokens()))
					.append(" tokens)</title></rect>");
			}
			else {
				svg.append(Numbers.count(selected.value(hour)))
					.append(" ")
					.append(selected.label().toLowerCase(Locale.ROOT))
					.append(selected.value(hour) == 1 ? " token" : " tokens")
					.append("</title></rect>");
			}
		}
		appendLatestTokens(svg, hours, slot, ceiling, bottom, selected);
		appendLabels(svg, hours, labels);
		if (max == 0) {
			svg.append("<text class=\"chart-note\" x=\"")
				.append(RIGHT)
				.append("\" y=\"")
				.append(bottom - 8)
				.append("\" text-anchor=\"end\">No tokens in this window</text>");
		}
		svg.append("</svg>");
		return html.append(svg).toString();
	}

	private static void axis(StringBuilder svg, long ceiling, int bottom, String name) {
		for (int line = 0; line <= 2; line++) {
			long value = ceiling * line / 2;
			int y = y(value, ceiling, bottom);
			svg.append("<line class=\"")
				.append(line == 0 ? "chart-baseline" : "chart-rule")
				.append("\" x1=\"")
				.append(LEFT)
				.append("\" y1=\"")
				.append(y)
				.append("\" x2=\"")
				.append(RIGHT)
				.append("\" y2=\"")
				.append(y)
				.append("\"/>");
			svg.append("<text class=\"chart-label\" x=\"")
				.append(LEFT - 10)
				.append("\" y=\"")
				.append(y + 4)
				.append("\" text-anchor=\"end\">")
				.append(Numbers.compact(value))
				.append("</text>");
		}
	}

	private static void appendGrid(StringBuilder svg, int n, int bottom) {
		for (int i : labelled(n)) {
			int x = x(i, n);
			svg.append("<line class=\"chart-rule-faint\" x1=\"")
				.append(x)
				.append("\" y1=\"")
				.append(TOP)
				.append("\" x2=\"")
				.append(x)
				.append("\" y2=\"")
				.append(bottom)
				.append("\"/>");
		}
	}

	private static void appendTrace(StringBuilder svg, List<Hour> hours, long ceiling, int bottom, String fillId) {
		int n = hours.size();
		if (n == 0) {
			return;
		}
		StringBuilder line = new StringBuilder();
		StringBuilder area = new StringBuilder();
		for (int i = 0; i < n; i++) {
			int x = x(i, n);
			int y = y(hours.get(i).requests(), ceiling, bottom);
			line.append(i == 0 ? "M" : "L").append(x).append(' ').append(y).append(' ');
			area.append(i == 0 ? "M" : "L").append(x).append(' ').append(y).append(' ');
		}
		area.append("L")
			.append(x(n - 1, n))
			.append(' ')
			.append(bottom)
			.append(" L")
			.append(x(0, n))
			.append(' ')
			.append(bottom)
			.append(" Z");
		svg.append("<path class=\"chart-area\" fill=\"url(#")
			.append(fillId)
			.append(")\" d=\"")
			.append(area)
			.append("\"/>");
		svg.append("<path class=\"chart-trace\" d=\"").append(line).append("\"/>");
	}

	private static void appendDots(StringBuilder svg, List<Hour> hours, long ceiling, int bottom) {
		int n = hours.size();
		if (n == 0 || n > 48) {
			return;
		}
		for (int i = 0; i < n; i++) {
			if (hours.get(i).requests() <= 0) {
				continue;
			}
			svg.append("<circle class=\"chart-dot\" cx=\"")
				.append(x(i, n))
				.append("\" cy=\"")
				.append(y(hours.get(i).requests(), ceiling, bottom))
				.append("\" r=\"2.6\"><title>")
				.append(local(hours.get(i).hour(), n))
				.append(": ")
				.append(Numbers.count(hours.get(i).requests()))
				.append(" requests</title></circle>");
		}
	}

	private static void appendLatest(StringBuilder svg, List<Hour> hours, long ceiling, int bottom) {
		int n = hours.size();
		if (n == 0 || hours.get(n - 1).requests() <= 0) {
			return;
		}
		long latest = hours.get(n - 1).requests();
		int y = Math.max(TOP + 12, y(latest, ceiling, bottom) - 12);
		svg.append("<text class=\"chart-last\" x=\"")
			.append(RIGHT)
			.append("\" y=\"")
			.append(y)
			.append("\" text-anchor=\"end\">")
			.append(Numbers.count(latest))
			.append("</text>");
	}

	private static void appendHits(StringBuilder svg, List<Hour> hours, int bottom, int hitBottom) {
		int n = hours.size();
		if (n == 0) {
			return;
		}
		double step = n == 1 ? RIGHT - LEFT : (double) (RIGHT - LEFT) / (n - 1);
		for (int i = 0; i < n; i++) {
			int left = (int) Math.round(x(i, n) - step / 2);
			int width = (int) Math.round(step);
			Hour hour = hours.get(i);
			svg.append("<rect class=\"chart-hit\" x=\"")
				.append(Math.max(LEFT, left))
				.append("\" y=\"")
				.append(TOP)
				.append("\" width=\"")
				.append(width)
				.append("\" height=\"")
				.append(hitBottom - TOP)
				.append("\"><title>")
				.append(local(hour.hour(), n))
				.append(": ")
				.append(Numbers.count(hour.requests()))
				.append(hour.requests() == 1 ? " request, " : " requests, ")
				.append(Numbers.count(hour.errors()))
				.append(hour.errors() == 1 ? " error, " : " errors, ")
				.append(Numbers.count(hour.cut()))
				.append(hour.cut() == 1 ? " cut" : " cuts")
				.append("</title></rect>");
		}
	}

	private static void appendIssues(StringBuilder svg, List<Hour> hours, long ceiling, int top, int bottom) {
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"")
			.append(top - 8)
			.append("\">Issues</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"")
			.append(top - 8)
			.append("\" text-anchor=\"end\">errors / cut</text>");
		svg.append("<line class=\"chart-rule-faint\" x1=\"")
			.append(LEFT)
			.append("\" y1=\"")
			.append(bottom)
			.append("\" x2=\"")
			.append(RIGHT)
			.append("\" y2=\"")
			.append(bottom)
			.append("\"/>");
		int n = hours.size();
		for (int i = 0; i < n; i++) {
			long errors = hours.get(i).errors();
			long cut = hours.get(i).cut();
			if (errors + cut <= 0) {
				continue;
			}
			int x = x(i, n);
			int errorsHeight = (int) Math.round((bottom - top) * (double) errors / ceiling);
			int cutHeight = (int) Math.round((bottom - top) * (double) cut / ceiling);
			if (errorsHeight > 0) {
				svg.append("<rect class=\"chart-error\" x=\"")
					.append(x - 1.5)
					.append("\" y=\"")
					.append(bottom - errorsHeight)
					.append("\" width=\"3\" height=\"")
					.append(Math.max(1, errorsHeight - (cutHeight > 0 ? 1 : 0)))
					.append("\" rx=\"1.5\"/>");
			}
			if (cutHeight > 0) {
				svg.append("<rect class=\"chart-cut\" x=\"")
					.append(x - 1.5)
					.append("\" y=\"")
					.append(bottom - errorsHeight - cutHeight)
					.append("\" width=\"3\" height=\"")
					.append(Math.max(1, cutHeight - 1))
					.append("\" rx=\"1.5\"/>");
			}
		}
	}

	private static void appendBar(StringBuilder svg, int x, int width, Hour hour, long ceiling, int bottom,
			@Nullable TokenKind selected) {
		long[] values = selected == null ? new long[] { hour.inputTokens(), hour.outputTokens(), hour.cacheReadTokens(),
				hour.cacheCreationTokens() } : new long[] { selected.value(hour) };
		String[] styles = selected == null
				? new String[] { "token-input", "token-output", "token-cache-read", "token-cache-creation" }
				: new String[] { selected.style() };
		int topmost = -1;
		for (int i = values.length - 1; i >= 0; i--) {
			if (values[i] > 0) {
				topmost = i;
				break;
			}
		}
		int base = bottom;
		for (int i = 0; i < values.length; i++) {
			if (values[i] <= 0) {
				continue;
			}
			int height = (int) Math.max(1, Math.round((bottom - TOP) * (double) values[i] / ceiling));
			int y = base - height;
			int drawn = Math.max(0, height - GAP);
			if (drawn > 0) {
				if (i == topmost && drawn > 3) {
					svg.append("<path class=\"")
						.append(styles[i])
						.append("\" d=\"")
						.append(roundedTop(x, y, width, drawn))
						.append("\"/>");
				}
				else {
					svg.append("<rect class=\"")
						.append(styles[i])
						.append("\" x=\"")
						.append(x)
						.append("\" y=\"")
						.append(y)
						.append("\" width=\"")
						.append(width)
						.append("\" height=\"")
						.append(drawn)
						.append("\"/>");
				}
			}
			base = y;
		}
	}

	private static String roundedTop(int x, int y, int width, int height) {
		int r = Math.min(3, Math.min(height, width / 2));
		return "M" + x + " " + (y + height) + " L" + x + " " + (y + r) + " Q" + x + " " + y + " " + (x + r) + " " + y
				+ " L" + (x + width - r) + " " + y + " Q" + (x + width) + " " + y + " " + (x + width) + " " + (y + r)
				+ " L" + (x + width) + " " + (y + height) + " Z";
	}

	private static void appendLatestTokens(StringBuilder svg, List<Hour> hours, double slot, long ceiling, int bottom,
			@Nullable TokenKind selected) {
		int n = hours.size();
		if (n == 0) {
			return;
		}
		Hour last = hours.get(n - 1);
		long total = selected == null ? last.tokens() : selected.value(last);
		if (total <= 0) {
			return;
		}
		int x = (int) Math.round(LEFT + slot * (n - 0.5));
		int y = Math.max(TOP + 10, y(total, ceiling, bottom) - 8);
		svg.append("<text class=\"chart-last\" x=\"")
			.append(x)
			.append("\" y=\"")
			.append(y)
			.append("\" text-anchor=\"middle\">")
			.append(Numbers.compact(total))
			.append("</text>");
	}

	private static void appendLabels(StringBuilder svg, List<Hour> hours, int labels) {
		int n = hours.size();
		for (int i : labelled(n)) {
			// the edge labels grow inward: centred, the first and last overflow the
			// viewBox
			String anchor = i == 0 ? "start" : i == n - 1 ? "end" : "middle";
			svg.append("<text class=\"chart-label\" x=\"")
				.append(x(i, n))
				.append("\" y=\"")
				.append(labels)
				.append("\" text-anchor=\"")
				.append(anchor)
				.append("\">")
				.append(local(hours.get(i).hour(), n))
				.append("</text>");
		}
	}

	private static List<Integer> labelled(int n) {
		List<Integer> labelled = new ArrayList<>();
		if (n == 0) {
			return labelled;
		}
		int stride = n <= 6 ? 1 : (int) Math.ceil(n / 6.0);
		for (int i = 0; i < n; i += stride) {
			labelled.add(i);
		}
		if (labelled.get(labelled.size() - 1) != n - 1 && n > 1) {
			labelled.add(n - 1);
		}
		return labelled;
	}

	private static String local(long epochHour, int count) {
		DateTimeFormatter format = DateTimeFormatter.ofPattern(count <= 12 ? "HH:mm" : "MM-dd HH", Locale.ROOT);
		return format.format(Instant.ofEpochSecond(epochHour * 3600L).atZone(ZoneId.systemDefault()));
	}

	/**
	 * The four kinds as links: one narrows the chart to its kind, the current one widens
	 * it back to the stack.
	 */
	private static String legend(String baseQuery, @Nullable TokenKind selected) {
		StringBuilder legend = new StringBuilder(512);
		for (TokenKind kind : TokenKind.values()) {
			boolean current = kind == selected;
			String href = current ? baseQuery : baseQuery + "&tokens=" + kind.key();
			String escaped = href.replace("&", "&amp;");
			// swap the chart in place: a navigation would scroll back to the top
			legend.append("<a class=\"chart-legend__item")
				.append(current ? " is-current" : "")
				.append("\" href=\"")
				.append(escaped)
				.append("\" hx-get=\"")
				.append(escaped)
				.append("\" hx-target=\"#token-trend\" hx-select=\"#token-trend\" hx-swap=\"outerHTML\" hx-push-url=\"true\"")
				.append(current ? " aria-current=\"true\"" : "")
				.append("><span class=\"chart-legend__swatch ")
				.append(kind.style())
				.append("\"></span>")
				.append(kind.label())
				.append("</a>");
		}
		return legend.toString();
	}

	private static String table(List<Hour> hours) {
		StringBuilder table = new StringBuilder(2048);
		table.append("<details class=\"chart-table\"><summary>Hourly figures</summary><table><thead><tr>")
			.append("<th scope=\"col\">Hour (local)</th><th scope=\"col\">Requests</th><th scope=\"col\">Errors</th>")
			.append("<th scope=\"col\">Cut</th><th scope=\"col\">Input</th><th scope=\"col\">Output</th>")
			.append("<th scope=\"col\">Cache read</th><th scope=\"col\">Cache creation</th></tr></thead><tbody>");
		for (Hour hour : hours) {
			table.append("<tr><th scope=\"row\">")
				.append(local(hour.hour(), hours.size()))
				.append("</th><td>")
				.append(Numbers.count(hour.requests()))
				.append("</td><td>")
				.append(Numbers.count(hour.errors()))
				.append("</td><td>")
				.append(Numbers.count(hour.cut()))
				.append("</td><td>")
				.append(Numbers.count(hour.inputTokens()))
				.append("</td><td>")
				.append(Numbers.count(hour.outputTokens()))
				.append("</td><td>")
				.append(Numbers.count(hour.cacheReadTokens()))
				.append("</td><td>")
				.append(Numbers.count(hour.cacheCreationTokens()))
				.append("</td></tr>");
		}
		return table.append("</tbody></table></details>").toString();
	}

	private static int x(int index, int count) {
		if (count <= 1) {
			return (LEFT + RIGHT) / 2;
		}
		return (int) Math.round(LEFT + (double) (RIGHT - LEFT) * index / (count - 1));
	}

	private static int y(long value, long ceiling, int bottom) {
		if (ceiling <= 0) {
			return bottom;
		}
		return bottom - (int) Math.round((bottom - TOP) * (double) value / ceiling);
	}

}
