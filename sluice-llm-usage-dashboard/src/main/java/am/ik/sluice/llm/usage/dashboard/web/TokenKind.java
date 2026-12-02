package am.ik.sluice.llm.usage.dashboard.web;

import am.ik.sluice.llm.usage.dashboard.usage.HourlyAggregates.Hour;
import am.ik.sluice.llm.usage.dashboard.usage.UsageAggregates.Totals;
import org.jspecify.annotations.Nullable;

/**
 * One of the four token kinds, as the token chart's legend names it and filters by. The
 * query parameter key is the filter's value ({@code tokens=input}).
 */
enum TokenKind {

	INPUT("input", "Input", "token-input"), OUTPUT("output", "Output", "token-output"),
	CACHE_READ("cache_read", "Cache read", "token-cache-read"),
	CACHE_CREATION("cache_creation", "Cache creation", "token-cache-creation");

	/** The {@code tokens} query parameter's value. */
	private final String key;

	private final String label;

	/** The CSS class that paints the kind's band and swatch. */
	private final String style;

	TokenKind(String key, String label, String style) {
		this.key = key;
		this.label = label;
		this.style = style;
	}

	String key() {
		return this.key;
	}

	String label() {
		return this.label;
	}

	String style() {
		return this.style;
	}

	long value(Totals totals) {
		return switch (this) {
			case INPUT -> totals.inputTokens();
			case OUTPUT -> totals.outputTokens();
			case CACHE_READ -> totals.cacheReadTokens();
			case CACHE_CREATION -> totals.cacheCreationTokens();
		};
	}

	long value(Hour hour) {
		return switch (this) {
			case INPUT -> hour.inputTokens();
			case OUTPUT -> hour.outputTokens();
			case CACHE_READ -> hour.cacheReadTokens();
			case CACHE_CREATION -> hour.cacheCreationTokens();
		};
	}

	/** The kind the parameter names; unknown or absent means no filter. */
	static @Nullable TokenKind parse(@Nullable String key) {
		if (key == null) {
			return null;
		}
		for (TokenKind kind : values()) {
			if (kind.key.equals(key.strip())) {
				return kind;
			}
		}
		return null;
	}

}
