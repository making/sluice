package am.ik.sluice.llm.usage.dashboard.web;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import am.ik.sluice.llm.usage.dashboard.usage.HourlyAggregates.Hour;
import am.ik.sluice.llm.usage.dashboard.usage.HourlyWindow;
import am.ik.sluice.llm.usage.dashboard.usage.LatencyDistribution;
import am.ik.sluice.llm.usage.dashboard.usage.Numbers;

/**
 * The latency charts: the mean per hour as a trace (the slowest of each hour in its
 * tooltip), and the window's cumulative distribution on a log time axis with the p50 /
 * p95 / p99 marked. Server-rendered inline SVG plus a details table; no script draws
 * them.
 */
final class LatencyChart {

	private static final int WIDTH = 760;

	private static final int LEFT = 60;

	private static final int RIGHT = 736;

	private static final int TOP = 30;

	private LatencyChart() {
	}

	/** The mean duration of every hour of the window, hours without requests in a gap. */
	static String trace(HourlyWindow window, List<Hour> hours, String name) {
		long maxMean = hours.stream().mapToLong(Hour::meanDurationMs).max().orElse(0);
		long ceiling = StripChart.ceiling(maxMean);
		int bottom = 190;
		int labels = bottom + 28;
		String id = "latency-trace-" + name.replaceAll("[^A-Za-z0-9]+", "-");
		StringBuilder svg = new StringBuilder(6144);
		svg.append("<svg class=\"chart\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(labels + 10)
			.append("\" role=\"img\" aria-labelledby=\"")
			.append(id)
			.append("\" preserveAspectRatio=\"xMidYMid meet\">")
			.append("<title id=\"")
			.append(id)
			.append("\">")
			.append(escape(name))
			.append(", mean per hour")
			.append(", ")
			.append(window.label())
			.append(", local time</title>")
			.append("<desc>Mean request duration per hour as a trace; each hour's slowest request is in its tooltip.</desc>");
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"16\">")
			.append(escape(name))
			.append("</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"16\" text-anchor=\"end\">mean per hour, local time</text>");
		axis(svg, ceiling, bottom);
		appendGrid(svg, hours.size(), bottom);
		appendTrace(svg, hours, ceiling, bottom);
		appendHits(svg, hours, bottom, labels);
		appendLabels(svg, hours, labels);
		if (maxMean == 0) {
			svg.append("<text class=\"chart-note\" x=\"")
				.append(RIGHT)
				.append("\" y=\"")
				.append(bottom - 8)
				.append("\" text-anchor=\"end\">No requests in this window</text>");
		}
		svg.append("</svg>");
		return svg.toString() + table(hours);
	}

	/**
	 * The cumulative share of requests at or under each duration, one step per band, on a
	 * base-10 time axis; the percentile markers name their values directly.
	 */
	static String distribution(HourlyWindow window, LatencyDistribution.Distribution distribution, String name) {
		if (distribution.empty()) {
			return "";
		}
		int bottom = 220;
		int labels = bottom + 28;
		int height = labels + 22;
		double logMax = Math.ceil(Math.log10(Math.max(distribution.maxMs(), 1_000)));
		double xMax = Math.pow(10, logMax);
		String id = "latency-distribution-" + name.replaceAll("[^A-Za-z0-9]+", "-");
		StringBuilder svg = new StringBuilder(8192);
		svg.append("<svg class=\"chart\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(height)
			.append("\" role=\"img\" aria-labelledby=\"")
			.append(id)
			.append("\" preserveAspectRatio=\"xMidYMid meet\">")
			.append("<title id=\"")
			.append(id)
			.append("\">")
			.append(escape(name))
			.append(" distribution")
			.append(", ")
			.append(window.label())
			.append("</title>")
			.append("<desc>")
			.append(Numbers.count(distribution.requests()))
			.append(" requests; cumulative share at or under each duration, log time. Mean ")
			.append(Numbers.duration(distribution.meanMs()))
			.append(", slowest ")
			.append(Numbers.duration(distribution.maxMs()))
			.append(". p50 ")
			.append(Numbers.duration(distribution.p50Ms()))
			.append(", p95 ")
			.append(Numbers.duration(distribution.p95Ms()))
			.append(", p99 ")
			.append(Numbers.duration(distribution.p99Ms()))
			.append(".</desc>");
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"16\">")
			.append(escape(name))
			.append(" distribution</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"16\" text-anchor=\"end\">mean ")
			.append(Numbers.duration(distribution.meanMs()))
			.append(", slowest ")
			.append(Numbers.duration(distribution.maxMs()))
			.append("</text>");
		appendShareAxis(svg, bottom);
		appendTimeAxis(svg, xMax, bottom, labels);
		appendCurve(svg, distribution, xMax, bottom);
		appendMarkers(svg, distribution, xMax, bottom);
		svg.append("</svg>");
		return svg.toString() + table(window, distribution);
	}

	private static void axis(StringBuilder svg, long ceiling, int bottom) {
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
				.append(value == 0 ? "0" : Numbers.duration(value))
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

	private static void appendTrace(StringBuilder svg, List<Hour> hours, long ceiling, int bottom) {
		int n = hours.size();
		if (n == 0) {
			return;
		}
		StringBuilder path = new StringBuilder();
		boolean drawing = false;
		for (int i = 0; i < n; i++) {
			Hour hour = hours.get(i);
			if (hour.requests() <= 0) {
				drawing = false;
				continue;
			}
			path.append(drawing ? "L" : "M")
				.append(x(i, n))
				.append(' ')
				.append(y(hour.meanDurationMs(), ceiling, bottom))
				.append(' ');
			drawing = true;
		}
		svg.append("<path class=\"chart-trace\" d=\"").append(path).append("\"/>");
		if (n <= 48) {
			for (int i = 0; i < n; i++) {
				Hour hour = hours.get(i);
				if (hour.requests() <= 0) {
					continue;
				}
				svg.append("<circle class=\"chart-dot\" cx=\"")
					.append(x(i, n))
					.append("\" cy=\"")
					.append(y(hour.meanDurationMs(), ceiling, bottom))
					.append("\" r=\"2.6\"/>");
			}
		}
	}

	private static void appendHits(StringBuilder svg, List<Hour> hours, int bottom, int labels) {
		int n = hours.size();
		if (n == 0) {
			return;
		}
		double step = n == 1 ? RIGHT - LEFT : (double) (RIGHT - LEFT) / (n - 1);
		for (int i = 0; i < n; i++) {
			int left = (int) Math.round(x(i, n) - step / 2);
			Hour hour = hours.get(i);
			svg.append("<rect class=\"chart-hit\" x=\"")
				.append(Math.max(LEFT, left))
				.append("\" y=\"")
				.append(TOP)
				.append("\" width=\"")
				.append((int) Math.round(step))
				.append("\" height=\"")
				.append(labels - TOP)
				.append("\"><title>")
				.append(local(hour.hour(), n))
				.append(": ");
			if (hour.requests() <= 0) {
				svg.append("no requests");
			}
			else {
				svg.append("mean ")
					.append(Numbers.duration(hour.meanDurationMs()))
					.append(", slowest ")
					.append(Numbers.duration(hour.maxDurationMs()))
					.append(", ")
					.append(Numbers.count(hour.requests()))
					.append(hour.requests() == 1 ? " request" : " requests");
			}
			svg.append("</title></rect>");
		}
	}

	private static void appendLabels(StringBuilder svg, List<Hour> hours, int labels) {
		int n = hours.size();
		for (int i : labelled(n)) {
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

	private static void appendShareAxis(StringBuilder svg, int bottom) {
		for (int line = 0; line <= 4; line++) {
			int share = line * 25;
			int y = shareY(share, bottom);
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
				.append(share)
				.append("%</text>");
		}
	}

	private static void appendTimeAxis(StringBuilder svg, double xMax, int bottom, int labels) {
		for (int power = 0; power <= (int) Math.round(Math.log10(xMax)); power++) {
			double millis = Math.pow(10, power);
			if (millis > xMax) {
				break;
			}
			double x = timeX(millis, xMax);
			svg.append("<line class=\"chart-rule-faint\" x1=\"")
				.append(x)
				.append("\" y1=\"")
				.append(TOP)
				.append("\" x2=\"")
				.append(x)
				.append("\" y2=\"")
				.append(bottom)
				.append("\"/>");
			svg.append("<text class=\"chart-label\" x=\"")
				.append(x)
				.append("\" y=\"")
				.append(labels)
				.append("\" text-anchor=\"")
				.append(power == 0 ? "start" : "middle")
				.append("\">")
				.append(tickLabel((long) millis))
				.append("</text>");
		}
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"")
			.append(labels + 18)
			.append("\" text-anchor=\"end\">log time</text>");
	}

	private static void appendCurve(StringBuilder svg, LatencyDistribution.Distribution distribution, double xMax,
			int bottom) {
		long cumulative = 0;
		int previousY = shareY(0, bottom);
		StringBuilder path = new StringBuilder();
		for (LatencyDistribution.Band band : distribution.bands()) {
			int x = (int) Math.round(timeX(Math.max(1, band.fromMs()), xMax));
			int toX = (int) Math.round(timeX(Math.max(1, band.toMs()), xMax));
			cumulative += band.requests();
			int y = shareY(cumulative * 100.0 / distribution.requests(), bottom);
			path.append(path.isEmpty() ? "M" : "L")
				.append(x)
				.append(' ')
				.append(previousY)
				.append(" L")
				.append(toX)
				.append(' ')
				.append(y)
				.append(' ');
			previousY = y;
			int share = (int) Math.round(band.requests() * 100.0 / distribution.requests());
			svg.append("<rect class=\"chart-hit\" x=\"")
				.append(x)
				.append("\" y=\"")
				.append(TOP)
				.append("\" width=\"")
				.append(Math.max(1, toX - x))
				.append("\" height=\"")
				.append(bottom - TOP)
				.append("\"><title>")
				.append(bandLabel(band))
				.append(": ")
				.append(Numbers.count(band.requests()))
				.append(band.requests() == 1 ? " request" : " requests")
				.append(" (")
				.append(share)
				.append("%)</title></rect>");
		}
		svg.append("<path class=\"chart-trace\" d=\"").append(path).append("\"/>");
	}

	private static void appendMarkers(StringBuilder svg, LatencyDistribution.Distribution distribution, double xMax,
			int bottom) {
		List<Marker> markers = new ArrayList<>();
		markers.add(new Marker("p50", distribution.p50Ms()));
		markers.add(new Marker("p95", distribution.p95Ms()));
		markers.add(new Marker("p99", distribution.p99Ms()));
		int level = 0;
		int lastX = Integer.MIN_VALUE;
		for (Marker marker : markers) {
			int x = (int) Math.round(timeX(Math.max(1, marker.millis()), xMax));
			svg.append("<line class=\"chart-latency-marker\" x1=\"")
				.append(x)
				.append("\" y1=\"")
				.append(TOP)
				.append("\" x2=\"")
				.append(x)
				.append("\" y2=\"")
				.append(bottom)
				.append("\"/>");
			// a label too close to the previous one drops a row
			level = x - lastX < 64 ? 1 - level : 0;
			int labelX = Math.max(LEFT + 24, Math.min(RIGHT - 24, x));
			svg.append("<text class=\"chart-latency-label\" x=\"")
				.append(labelX)
				.append("\" y=\"")
				.append(TOP + 14 + level * 16)
				.append("\" text-anchor=\"middle\">")
				.append(marker.label())
				.append(' ')
				.append(Numbers.duration(marker.millis()))
				.append("</text>");
			lastX = x;
		}
	}

	private static String table(List<Hour> hours) {
		StringBuilder table = new StringBuilder(2048);
		table.append("<details class=\"chart-table\"><summary>Latency per hour</summary><table class=\"ledger\">")
			.append("<thead><tr><th scope=\"col\">Hour (local)</th><th scope=\"col\" class=\"num\">Requests</th>")
			.append("<th scope=\"col\" class=\"num\">Mean</th><th scope=\"col\" class=\"num\">Slowest</th></tr></thead><tbody>");
		for (Hour hour : hours) {
			if (hour.requests() <= 0) {
				continue;
			}
			table.append("<tr><td class=\"mono\">")
				.append(local(hour.hour(), hours.size()))
				.append("</td><td class=\"num\">")
				.append(Numbers.count(hour.requests()))
				.append("</td><td class=\"num\">")
				.append(Numbers.duration(hour.meanDurationMs()))
				.append("</td><td class=\"num\">")
				.append(Numbers.duration(hour.maxDurationMs()))
				.append("</td></tr>");
		}
		return table.append("</tbody></table></details>").toString();
	}

	private static String table(HourlyWindow window, LatencyDistribution.Distribution distribution) {
		StringBuilder table = new StringBuilder(2048);
		table.append("<details class=\"chart-table\"><summary>Latency bands</summary><table class=\"ledger\">")
			.append("<thead><tr><th scope=\"col\">Duration</th><th scope=\"col\" class=\"num\">Requests</th>")
			.append("<th scope=\"col\" class=\"num\">Share</th></tr></thead><tbody>");
		for (LatencyDistribution.Band band : distribution.bands()) {
			table.append("<tr><td class=\"mono\">")
				.append(bandLabel(band))
				.append("</td><td class=\"num\">")
				.append(Numbers.count(band.requests()))
				.append("</td><td class=\"num\">")
				.append(Numbers.percent(band.requests(), distribution.requests()))
				.append("</td></tr>");
		}
		return table.append("</tbody></table></details>").toString();
	}

	private static String bandLabel(LatencyDistribution.Band band) {
		return Numbers.duration(band.fromMs()) + "–" + Numbers.duration(band.toMs());
	}

	/** A log axis tick: milliseconds under a second, whole seconds past it. */
	private static String tickLabel(long millis) {
		return millis < 1_000 ? millis + " ms" : Numbers.count(millis / 1_000) + " s";
	}

	private static int shareY(double share, int bottom) {
		return (int) Math.round(bottom - (bottom - TOP) * Math.min(100, share) / 100.0);
	}

	private static double timeX(double millis, double xMax) {
		return LEFT + (Math.log10(millis) / Math.log10(xMax)) * (RIGHT - LEFT);
	}

	private static int x(int index, int count) {
		if (count <= 1) {
			return (LEFT + RIGHT) / 2;
		}
		return LEFT + (int) Math.round((double) (RIGHT - LEFT) * index / (count - 1));
	}

	private static int y(long value, long ceiling, int bottom) {
		if (ceiling <= 0) {
			return bottom;
		}
		return bottom - (int) Math.round((bottom - TOP) * (double) value / ceiling);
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

	private static String escape(String value) {
		return value.replace("&", "&amp;").replace("<", "&lt;");
	}

	private record Marker(String label, long millis) {
	}

}
