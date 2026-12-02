package am.ik.sluice.llm.usage.dashboard.web;

import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import am.ik.sluice.llm.usage.dashboard.usage.Numbers;
import am.ik.sluice.llm.usage.dashboard.usage.UsageAggregates.DayPoint;
import am.ik.sluice.llm.usage.dashboard.usage.UsageAggregates.Totals;
import am.ik.sluice.llm.usage.dashboard.usage.UsageRange;

/**
 * The period's requests per UTC day as a ruled trace, with the daily errors in a thin
 * strip beneath (a small multiple, never a second y-axis on the same plot).
 * Server-rendered inline SVG plus a details table; no script draws it.
 */
final class StripChart {

	private static final int WIDTH = 760;

	private static final int LEFT = 60;

	private static final int RIGHT = 736;

	private static final int TOP = 30;

	private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("MM-dd", Locale.ROOT);

	private StripChart() {
	}

	static String render(UsageRange range, List<DayPoint> points) {
		long maxRequests = points.stream().mapToLong(point -> point.totals().requests()).max().orElse(0);
		long maxErrors = points.stream().mapToLong(point -> point.totals().errors()).max().orElse(0);
		long requestsCeiling = ceiling(maxRequests);
		long errorsCeiling = ceiling(maxErrors);
		boolean errors = maxErrors > 0;
		int bottom = errors ? 176 : 208;
		int labels = bottom + 30;
		int height = errors ? labels + 62 : labels + 26;
		StringBuilder svg = new StringBuilder(6144);
		svg.append("<svg class=\"chart\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(height)
			.append("\" role=\"img\" aria-labelledby=\"requests-title\" preserveAspectRatio=\"xMidYMid meet\">");
		svg.append("<title id=\"requests-title\">Requests per UTC day, ").append(range.label()).append("</title>");
		svg.append("<desc>Requests per day as a trace; ")
			.append(errors ? "errors per day as ticks beneath." : "no errors in this range.")
			.append("</desc>");
		svg.append("<defs><linearGradient id=\"requests-fill\" x1=\"0\" y1=\"0\" x2=\"0\" y2=\"1\">")
			.append("<stop offset=\"0\" class=\"chart-area-top\"/><stop offset=\"1\" class=\"chart-area-bottom\"/>")
			.append("</linearGradient></defs>");
		svg.append("<text class=\"chart-name\" x=\"").append(LEFT).append("\" y=\"16\">Requests</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"16\" text-anchor=\"end\">per UTC day</text>");

		for (int line = 0; line <= 2; line++) {
			long value = requestsCeiling * line / 2;
			int y = y(value, requestsCeiling, bottom);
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
		appendGrid(svg, points, bottom);
		appendTrace(svg, points, requestsCeiling, bottom);
		appendDots(svg, points, requestsCeiling, bottom);
		appendLatest(svg, points, requestsCeiling, bottom);
		appendHits(svg, points, bottom, errors ? bottom + 62 : labels);
		appendDays(svg, points, labels);
		if (errors) {
			appendErrors(svg, points, errorsCeiling, bottom, labels);
		}
		else {
			svg.append("<text class=\"chart-note\" x=\"")
				.append(LEFT)
				.append("\" y=\"")
				.append(labels + 18)
				.append("\">No errors in this range</text>");
		}
		svg.append("</svg>");
		return svg.toString() + table(points);
	}

	private static void appendGrid(StringBuilder svg, List<DayPoint> points, int bottom) {
		int n = points.size();
		if (n == 0) {
			return;
		}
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

	private static void appendTrace(StringBuilder svg, List<DayPoint> points, long ceiling, int bottom) {
		if (points.isEmpty()) {
			return;
		}
		int n = points.size();
		StringBuilder line = new StringBuilder();
		StringBuilder area = new StringBuilder();
		for (int i = 0; i < n; i++) {
			int x = x(i, n);
			int y = y(points.get(i).totals().requests(), ceiling, bottom);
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
		svg.append("<path class=\"chart-area\" fill=\"url(#requests-fill)\" d=\"").append(area).append("\"/>");
		svg.append("<path class=\"chart-trace\" d=\"").append(line).append("\"/>");
	}

	private static void appendDots(StringBuilder svg, List<DayPoint> points, long ceiling, int bottom) {
		int n = points.size();
		if (n == 0 || n > 40) {
			return;
		}
		for (int i = 0; i < n; i++) {
			if (points.get(i).totals().requests() <= 0) {
				continue;
			}
			svg.append("<circle class=\"chart-dot\" cx=\"")
				.append(x(i, n))
				.append("\" cy=\"")
				.append(y(points.get(i).totals().requests(), ceiling, bottom))
				.append("\" r=\"2.6\"><title>")
				.append(points.get(i).day())
				.append(": ")
				.append(Numbers.count(points.get(i).totals().requests()))
				.append(" requests</title></circle>");
		}
	}

	/**
	 * The latest day's count as a direct label, so the chart never needs a hover to read.
	 */
	private static void appendLatest(StringBuilder svg, List<DayPoint> points, long ceiling, int bottom) {
		int n = points.size();
		if (n == 0 || points.get(n - 1).totals().requests() <= 0) {
			return;
		}
		long latest = points.get(n - 1).totals().requests();
		int y = Math.max(TOP + 12, y(latest, ceiling, bottom) - 12);
		svg.append("<text class=\"chart-last\" x=\"")
			.append(RIGHT)
			.append("\" y=\"")
			.append(y)
			.append("\" text-anchor=\"end\">")
			.append(Numbers.count(latest))
			.append("</text>");
	}

	/** Per-day hit targets with their native tooltips; the trace itself stays thin. */
	private static void appendHits(StringBuilder svg, List<DayPoint> points, int bottom, int hitBottom) {
		int n = points.size();
		if (n == 0) {
			return;
		}
		double step = n == 1 ? RIGHT - LEFT : (double) (RIGHT - LEFT) / (n - 1);
		for (int i = 0; i < n; i++) {
			int left = (int) Math.round(x(i, n) - step / 2);
			int width = (int) Math.round(step);
			Totals totals = points.get(i).totals();
			svg.append("<rect class=\"chart-hit\" x=\"")
				.append(Math.max(LEFT, left))
				.append("\" y=\"")
				.append(TOP)
				.append("\" width=\"")
				.append(width)
				.append("\" height=\"")
				.append(hitBottom - TOP)
				.append("\"><title>")
				.append(points.get(i).day())
				.append(": ")
				.append(Numbers.count(totals.requests()))
				.append(totals.requests() == 1 ? " request, " : " requests, ")
				.append(Numbers.count(totals.errors()))
				.append(totals.errors() == 1 ? " error" : " errors")
				.append("</title></rect>");
		}
	}

	private static void appendDays(StringBuilder svg, List<DayPoint> points, int labels) {
		int n = points.size();
		if (n == 0) {
			return;
		}
		for (int i : labelled(n)) {
			int x = x(i, n);
			String anchor = i == 0 ? "start" : i == n - 1 ? "end" : "middle";
			svg.append("<text class=\"chart-label\" x=\"")
				.append(x)
				.append("\" y=\"")
				.append(labels)
				.append("\" text-anchor=\"")
				.append(anchor)
				.append("\">")
				.append(points.get(i).day().format(DAY))
				.append("</text>");
		}
	}

	private static void appendErrors(StringBuilder svg, List<DayPoint> points, long ceiling, int bottom, int labels) {
		int top = bottom + 56;
		int strip = bottom + 80;
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"")
			.append(top - 8)
			.append("\">Errors</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"")
			.append(top - 8)
			.append("\" text-anchor=\"end\">max ")
			.append(Numbers.compact(ceiling))
			.append("</text>");
		svg.append("<line class=\"chart-rule-faint\" x1=\"")
			.append(LEFT)
			.append("\" y1=\"")
			.append(strip)
			.append("\" x2=\"")
			.append(RIGHT)
			.append("\" y2=\"")
			.append(strip)
			.append("\"/>");
		int n = points.size();
		for (int i = 0; i < n; i++) {
			long errors = points.get(i).totals().errors();
			if (errors <= 0) {
				continue;
			}
			int x = x(i, n);
			int height = (int) Math.max(2, Math.round((strip - top) * (double) errors / ceiling));
			svg.append("<rect class=\"chart-error\" x=\"")
				.append(x - 1.5)
				.append("\" y=\"")
				.append(strip - height)
				.append("\" width=\"3\" height=\"")
				.append(height)
				.append("\" rx=\"1.5\"><title>")
				.append(points.get(i).day())
				.append(": ")
				.append(Numbers.count(errors))
				.append(" errors</title></rect>");
		}
	}

	private static List<Integer> labelled(int n) {
		List<Integer> labelled = new ArrayList<>();
		if (n <= 7) {
			for (int i = 0; i < n; i++) {
				labelled.add(i);
			}
			return labelled;
		}
		int stride = (int) Math.ceil(n / 6.0);
		for (int i = 0; i < n; i += stride) {
			labelled.add(i);
		}
		if (labelled.get(labelled.size() - 1) != n - 1) {
			labelled.add(n - 1);
		}
		return labelled;
	}

	private static String table(List<DayPoint> points) {
		StringBuilder table = new StringBuilder(2048);
		table.append("<details class=\"chart-table\"><summary>Daily figures</summary><table><thead><tr>")
			.append("<th scope=\"col\">Day (UTC)</th><th scope=\"col\">Requests</th><th scope=\"col\">Errors</th>")
			.append("<th scope=\"col\">Input</th><th scope=\"col\">Output</th><th scope=\"col\">Cache read</th>")
			.append("<th scope=\"col\">Cache creation</th></tr></thead><tbody>");
		for (DayPoint point : points) {
			Totals totals = point.totals();
			table.append("<tr><th scope=\"row\">")
				.append(point.day())
				.append("</th><td>")
				.append(Numbers.count(totals.requests()))
				.append("</td><td>")
				.append(Numbers.count(totals.errors()))
				.append("</td><td>")
				.append(Numbers.count(totals.inputTokens()))
				.append("</td><td>")
				.append(Numbers.count(totals.outputTokens()))
				.append("</td><td>")
				.append(Numbers.count(totals.cacheReadTokens()))
				.append("</td><td>")
				.append(Numbers.count(totals.cacheCreationTokens()))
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

	/** A round ceiling at least the value: 1, 2 or 5 times a power of ten. */
	static long ceiling(long value) {
		if (value <= 1) {
			return 1;
		}
		long magnitude = (long) Math.pow(10, Math.floor(Math.log10(value)));
		for (long step : new long[] { 1, 2, 5, 10 }) {
			long candidate = magnitude * step;
			if (value <= candidate) {
				return candidate;
			}
		}
		return magnitude * 10;
	}

}
