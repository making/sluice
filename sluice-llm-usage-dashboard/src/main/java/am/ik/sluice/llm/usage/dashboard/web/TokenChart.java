package am.ik.sluice.llm.usage.dashboard.web;

import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import am.ik.sluice.llm.usage.dashboard.usage.Numbers;
import am.ik.sluice.llm.usage.dashboard.usage.UsageAggregates.DayPoint;
import am.ik.sluice.llm.usage.dashboard.usage.UsageAggregates.Totals;
import am.ik.sluice.llm.usage.dashboard.usage.UsageRange;
import org.jspecify.annotations.Nullable;

/**
 * The four token kinds stacked per UTC day: one bar a day, input at the bottom through
 * cache creation at the top, with a legend that names each band (identity is never colour
 * alone). The daily figures table beside the requests chart carries the same numbers.
 */
final class TokenChart {

	private static final int WIDTH = 760;

	private static final int LEFT = 60;

	private static final int RIGHT = 736;

	private static final int TOP = 30;

	private static final int BOTTOM = 214;

	private static final int LABEL_Y = 240;

	private static final int HEIGHT = 264;

	private static final int GAP = 2;

	private static final DateTimeFormatter DAY = DateTimeFormatter.ofPattern("MM-dd", Locale.ROOT);

	private TokenChart() {
	}

	static String render(UsageRange range, List<DayPoint> points, @Nullable TokenKind selected, String baseQuery) {
		long max = points.stream()
			.mapToLong(point -> selected == null ? point.totals().tokens() : selected.value(point.totals()))
			.max()
			.orElse(0);
		long ceiling = StripChart.ceiling(max);
		StringBuilder html = new StringBuilder(6144);
		html.append("<div class=\"chart-legend\">").append(legend(baseQuery, selected)).append("</div>");
		StringBuilder svg = new StringBuilder(6144);
		svg.append("<svg class=\"chart\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(HEIGHT)
			.append("\" role=\"img\" aria-labelledby=\"tokens-title\" preserveAspectRatio=\"xMidYMid meet\">")
			.append("<title id=\"tokens-title\">")
			.append(selected == null ? "Tokens per UTC day, by kind, " : selected.label() + " tokens per UTC day, ")
			.append(range.label())
			.append("</title>")
			.append("<desc>")
			.append(selected == null ? "Stacked daily bars: input, output, cache read and cache creation."
					: selected.label() + " tokens per day as bars.")
			.append("</desc>");
		svg.append("<text class=\"chart-name\" x=\"")
			.append(LEFT)
			.append("\" y=\"16\">")
			.append(selected == null ? "Tokens" : selected.label())
			.append("</text>");
		svg.append("<text class=\"chart-sub\" x=\"")
			.append(RIGHT)
			.append("\" y=\"16\" text-anchor=\"end\">per UTC day")
			.append(selected == null ? ", stacked" : "")
			.append("</text>");
		for (int line = 0; line <= 2; line++) {
			long value = ceiling * line / 2;
			int y = y(value, ceiling);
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
		int n = points.size();
		double slot = n == 0 ? 0 : (double) (RIGHT - LEFT) / n;
		int width = n == 1 ? 40 : (int) Math.max(2, Math.min(32, Math.round(slot * 0.6)));
		appendGrid(svg, n, slot);
		for (int i = 0; i < n; i++) {
			Totals totals = points.get(i).totals();
			int x = (int) Math.round(LEFT + slot * (i + 0.5) - width / 2.0);
			appendBar(svg, x, width, totals, ceiling, selected);
			svg.append("<rect class=\"chart-hit\" x=\"")
				.append((int) Math.round(LEFT + slot * i))
				.append("\" y=\"")
				.append(TOP)
				.append("\" width=\"")
				.append((int) Math.round(slot))
				.append("\" height=\"")
				.append(BOTTOM - TOP)
				.append("\"><title>")
				.append(points.get(i).day())
				.append(selected == null ? ": input " : ": ");
			if (selected == null) {
				svg.append(Numbers.count(totals.inputTokens()))
					.append(", output ")
					.append(Numbers.count(totals.outputTokens()))
					.append(", cache read ")
					.append(Numbers.count(totals.cacheReadTokens()))
					.append(", cache creation ")
					.append(Numbers.count(totals.cacheCreationTokens()))
					.append(" (")
					.append(Numbers.count(totals.tokens()))
					.append(" tokens)</title></rect>");
			}
			else {
				svg.append(Numbers.count(selected.value(totals)))
					.append(" ")
					.append(selected.label().toLowerCase(Locale.ROOT))
					.append(selected.value(totals) == 1 ? " token" : " tokens")
					.append("</title></rect>");
			}
		}
		appendLatest(svg, points, slot, width, ceiling, selected);
		appendDays(svg, points, slot);
		if (max == 0) {
			svg.append("<text class=\"chart-note\" x=\"")
				.append(RIGHT)
				.append("\" y=\"")
				.append(BOTTOM - 8)
				.append("\" text-anchor=\"end\">No tokens in this range</text>");
		}
		svg.append("</svg>");
		return html.append(svg).toString();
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

	private static void appendGrid(StringBuilder svg, int n, double slot) {
		if (n == 0) {
			return;
		}
		for (int i : labelled(n)) {
			int x = (int) Math.round(LEFT + slot * (i + 0.5));
			svg.append("<line class=\"chart-rule-faint\" x1=\"")
				.append(x)
				.append("\" y1=\"")
				.append(TOP)
				.append("\" x2=\"")
				.append(x)
				.append("\" y2=\"")
				.append(BOTTOM)
				.append("\"/>");
		}
	}

	private static void appendBar(StringBuilder svg, int x, int width, Totals totals, long ceiling,
			@Nullable TokenKind selected) {
		long[] values = selected == null ? new long[] { totals.inputTokens(), totals.outputTokens(),
				totals.cacheReadTokens(), totals.cacheCreationTokens() } : new long[] { selected.value(totals) };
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
		int bottom = BOTTOM;
		for (int i = 0; i < values.length; i++) {
			if (values[i] <= 0) {
				continue;
			}
			int height = (int) Math.max(1, Math.round((BOTTOM - TOP) * (double) values[i] / ceiling));
			int y = bottom - height;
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
			bottom = y;
		}
	}

	private static String roundedTop(int x, int y, int width, int height) {
		int r = Math.min(3, Math.min(height, width / 2));
		return "M" + x + " " + (y + height) + " L" + x + " " + (y + r) + " Q" + x + " " + y + " " + (x + r) + " " + y
				+ " L" + (x + width - r) + " " + y + " Q" + (x + width) + " " + y + " " + (x + width) + " " + (y + r)
				+ " L" + (x + width) + " " + (y + height) + " Z";
	}

	private static void appendLatest(StringBuilder svg, List<DayPoint> points, double slot, int width, long ceiling,
			@Nullable TokenKind selected) {
		int n = points.size();
		if (n == 0) {
			return;
		}
		Totals last = points.get(n - 1).totals();
		long total = selected == null ? last.tokens() : selected.value(last);
		if (total <= 0) {
			return;
		}
		int x = (int) Math.round(LEFT + slot * (n - 0.5));
		int y = Math.max(TOP + 10, y(total, ceiling) - 8);
		svg.append("<text class=\"chart-last\" x=\"")
			.append(x)
			.append("\" y=\"")
			.append(y)
			.append("\" text-anchor=\"middle\">")
			.append(Numbers.compact(total))
			.append("</text>");
	}

	private static void appendDays(StringBuilder svg, List<DayPoint> points, double slot) {
		for (int i : labelled(points.size())) {
			svg.append("<text class=\"chart-label\" x=\"")
				.append((int) Math.round(LEFT + slot * (i + 0.5)))
				.append("\" y=\"")
				.append(LABEL_Y)
				.append("\" text-anchor=\"middle\">")
				.append(points.get(i).day().format(DAY))
				.append("</text>");
		}
	}

	private static List<Integer> labelled(int n) {
		List<Integer> labelled = new ArrayList<>();
		if (n == 0) {
			return labelled;
		}
		int stride = n <= 7 ? 1 : (int) Math.ceil(n / 6.0);
		for (int i = 0; i < n; i += stride) {
			labelled.add(i);
		}
		if (labelled.get(labelled.size() - 1) != n - 1) {
			labelled.add(n - 1);
		}
		return labelled;
	}

	private static int y(long value, long ceiling) {
		if (ceiling <= 0) {
			return BOTTOM;
		}
		return BOTTOM - (int) Math.round((BOTTOM - TOP) * (double) value / ceiling);
	}

}
