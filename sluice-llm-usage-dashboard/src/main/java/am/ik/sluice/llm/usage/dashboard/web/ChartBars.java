package am.ik.sluice.llm.usage.dashboard.web;

import java.util.List;

import am.ik.sluice.llm.usage.dashboard.usage.Numbers;

/**
 * A ranked horizontal bar chart: one measure, its bar lengths compared, the value and its
 * share labelled at the end, and every row carrying its exact figure as a tooltip. The
 * table below the chart is the same data for a screen reader.
 */
final class ChartBars {

	private static final int WIDTH = 760;

	private static final int LABEL_LEFT = 4;

	private static final int BAR_LEFT = 250;

	private static final int BAR_RIGHT = 606;

	private static final int VALUE_RIGHT = 748;

	private static final int ROW = 34;

	private static final int TOP = 12;

	private ChartBars() {
	}

	/**
	 * One ranked row: its label, the measure, the share of the whole as display text, and
	 * the tone its bar wears ({@code measure}, {@code ok}, {@code cut}, {@code fault},
	 * {@code other}).
	 */
	record Bar(String label, long value, String share, String tone) {
	}

	static String render(String title, List<Bar> bars, boolean compact) {
		if (bars.isEmpty()) {
			return "";
		}
		long max = bars.stream().mapToLong(Bar::value).max().orElse(0);
		int height = TOP + bars.size() * ROW + 8;
		StringBuilder svg = new StringBuilder(2048);
		svg.append("<svg class=\"chart chart--bars\" viewBox=\"0 0 ")
			.append(WIDTH)
			.append(' ')
			.append(height)
			.append("\" role=\"img\" aria-label=\"")
			.append(escape(title))
			.append("\">");
		for (int i = 0; i < bars.size(); i++) {
			Bar bar = bars.get(i);
			int y = TOP + i * ROW;
			int length = max <= 0 ? 0 : (int) Math.round((BAR_RIGHT - BAR_LEFT) * (double) bar.value() / max);
			svg.append("<text class=\"chart-bars__label\" x=\"")
				.append(LABEL_LEFT)
				.append("\" y=\"")
				.append(y + 16)
				.append("\">")
				.append(escape(truncate(bar.label())))
				.append("</text>");
			svg.append("<rect class=\"chart-bars__track\" x=\"")
				.append(BAR_LEFT)
				.append("\" y=\"")
				.append(y + 5)
				.append("\" width=\"")
				.append(BAR_RIGHT - BAR_LEFT)
				.append("\" height=\"10\" rx=\"2\"/>");
			if (length > 0) {
				svg.append("<rect class=\"chart-bars__bar chart-bars__bar--")
					.append(bar.tone())
					.append("\" x=\"")
					.append(BAR_LEFT)
					.append("\" y=\"")
					.append(y + 5)
					.append("\" width=\"")
					.append(length)
					.append("\" height=\"10\" rx=\"2\"><title>")
					.append(escape(bar.label()))
					.append(": ")
					.append(Numbers.count(bar.value()))
					.append(" tokens (")
					.append(bar.share())
					.append(")</title></rect>");
			}
			svg.append("<text class=\"chart-bars__value\" x=\"")
				.append(VALUE_RIGHT)
				.append("\" y=\"")
				.append(y + 16)
				.append("\" text-anchor=\"end\">")
				.append(compact ? Numbers.compact(bar.value()) : Numbers.count(bar.value()))
				.append("<tspan class=\"chart-bars__note\"> ")
				.append(bar.share())
				.append("</tspan></text>");
		}
		return svg.append("</svg>").toString();
	}

	private static String truncate(String label) {
		return label.length() <= 28 ? label : label.substring(0, 27) + "…";
	}

	private static String escape(String value) {
		return value.replace("&", "&amp;")
			.replace("<", "&lt;")
			.replace(">", "&gt;")
			.replace("\"", "&quot;")
			.replace("'", "&#39;");
	}

}
