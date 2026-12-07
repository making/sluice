package am.ik.sluice.client.filter;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.jspecify.annotations.Nullable;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Holds the requests in flight on a route at {@code args.max}, answering a request past
 * it {@code 429} in the upstream's place, at once, with {@code Retry-After}. A request is
 * in flight from its head to the end of its response; it is released at the response's
 * body end (complete or cut), at a response with no body, and when no response comes or
 * another filter answers locally.
 * <p>
 * The count belongs to the route, not to the filter: a route served by several upstream
 * entries makes one filter for each, and they share the route's count, as the route's
 * total is what the limit is. Two uses on one route naming different {@code max} stop the
 * client's start. {@code paths} limits what is counted; unset counts every request.
 */
final class ConcurrencyFilter implements UpstreamFilter {

	/** The name routes use this filter by. */
	static final String NAME = "concurrency";

	private static final Set<String> ARGS = Set.of("max", "retry-after");

	private static final byte[] BODY = "too many requests in flight on this route\n".getBytes(StandardCharsets.UTF_8);

	private final RouteLimit limit;

	private final long retryAfter;

	private ConcurrencyFilter(RouteLimit limit, long retryAfter) {
		this.limit = limit;
		this.retryAfter = retryAfter;
	}

	/** The factory of this filter, holding the count of each route. */
	static UpstreamFilterFactory factory() {
		return new Factory();
	}

	@Override
	public @Nullable Exchange onRequest(Request request, Headers headers) {
		if (this.limit.inFlight.incrementAndGet() > this.limit.max) {
			this.limit.inFlight.decrementAndGet();
			this.limit.refusals.increment();
			return new Refusal(this.retryAfter);
		}
		return new Counted(this.limit);
	}

	/** The uses of one client, one count for each route. */
	private static final class Factory implements UpstreamFilterFactory {

		private final Map<String, RouteLimit> limits = new ConcurrentHashMap<>();

		@Override
		public String name() {
			return NAME;
		}

		@Override
		public UpstreamFilter create(Context context) {
			Map<String, String> args = context.settings().args();
			for (String arg : args.keySet()) {
				if (!ARGS.contains(arg)) {
					throw new IllegalArgumentException("filter " + NAME + " takes no argument " + arg);
				}
			}
			int max = positive(args.get("max"), "max", Integer.MAX_VALUE);
			long retryAfter = positive(args.getOrDefault("retry-after", "1"), "retry-after", Long.MAX_VALUE);
			// created once for the route; micrometer refuses one gauge under a name twice
			RouteLimit limit = this.limits.computeIfAbsent(context.route(),
					route -> new RouteLimit(route, context.meters(), max));
			if (limit.max != max) {
				throw new IllegalArgumentException("filter " + NAME + " on route " + context.route() + " is given max "
						+ limit.max + " and " + max + ": a route has one limit");
			}
			return new ConcurrencyFilter(limit, retryAfter);
		}

		private static int positive(@Nullable String value, String arg, int ceiling) {
			long parsed = parse(value, arg);
			if (parsed < 1 || parsed > ceiling) {
				throw new IllegalArgumentException("filter " + NAME + " takes a positive " + arg + ", not " + value);
			}
			return (int) parsed;
		}

		private static long positive(@Nullable String value, String arg, long ceiling) {
			long parsed = parse(value, arg);
			if (parsed < 1 || parsed > ceiling) {
				throw new IllegalArgumentException(
						"filter " + NAME + " takes a positive " + arg + " in seconds, not " + value);
			}
			return parsed;
		}

		private static long parse(@Nullable String value, String arg) {
			if (value == null) {
				throw new IllegalArgumentException("filter " + NAME + " needs " + arg);
			}
			try {
				return Long.parseLong(value.trim());
			}
			catch (NumberFormatException e) {
				throw new IllegalArgumentException("filter " + NAME + " takes a positive " + arg + ", not " + value);
			}
		}

	}

	/** A route's requests in flight, and its meters, made once. */
	private static final class RouteLimit {

		private final AtomicInteger inFlight = new AtomicInteger();

		private final Counter refusals;

		private final int max;

		RouteLimit(String route, MeterRegistry meters, int max) {
			this.max = max;
			Gauge.builder("sluice.client.filter.concurrency.in.flight", this.inFlight, AtomicInteger::get)
				.description("Requests in flight on a route, as its concurrency filter counted them")
				.tag("route", route)
				.register(meters);
			this.refusals = Counter.builder("sluice.client.filter.concurrency.refused")
				.description("Requests a route's concurrency filter answered 429: past its limit")
				.tag("route", route)
				.register(meters);
		}

	}

	/** A request over the limit: answered 429, not counted. */
	private record Refusal(long retryAfter) implements Exchange {

		@Override
		public LocalResponse localResponse() {
			return new LocalResponse(429,
					List.of("Content-Type: text/plain; charset=utf-8", "Retry-After: " + this.retryAfter), BODY);
		}

		@Override
		public @Nullable BodyHandler onResponse(int status, Headers headers, boolean bodiless) {
			return null;
		}

	}

	/** A counted request: its place given back once, however it ends. */
	private static final class Counted implements Exchange {

		private final RouteLimit limit;

		private final AtomicBoolean released = new AtomicBoolean();

		Counted(RouteLimit limit) {
			this.limit = limit;
		}

		@Override
		public @Nullable BodyHandler onResponse(int status, Headers headers, boolean bodiless) {
			if (bodiless) {
				release();
				return null;
			}
			return new BodyObserver() {

				@Override
				public void onData(byte[] bytes, int offset, int length) {
				}

				@Override
				public void onEnd(boolean complete) {
					release();
				}

			};
		}

		@Override
		public void abandon() {
			release();
		}

		private void release() {
			if (this.released.compareAndSet(false, true)) {
				this.limit.inFlight.decrementAndGet();
			}
		}

	}

}
