package am.ik.sluice.client.filter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import am.ik.sluice.client.config.FilterConfig;
import am.ik.sluice.client.filter.UpstreamFilter.BodyHandler;
import am.ik.sluice.client.filter.UpstreamFilter.Exchange;
import am.ik.sluice.client.filter.UpstreamFilter.Headers;
import am.ik.sluice.client.filter.UpstreamFilter.LocalResponse;
import am.ik.sluice.tunnel.TunnelBudget;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * The requests in flight a route may have, counted across its connections and given back
 * however each of them ends; a request past the limit is answered {@code 429} in the
 * upstream's place.
 */
@SuppressWarnings("NullAway")
class ConcurrencyFilterTest {

	private static final String ROUTE = "route.test";

	private static final Duration TIMEOUT = Duration.ofSeconds(20);

	private static final String LIMIT_BODY = "too many requests in flight on this route\n";

	/** Holds one request of the route to the upstream. */
	@Test
	void aRequestOverTheRouteLimitIsAnsweredAndNeverReachesTheUpstream() throws Exception {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		UpstreamFilter chain = chain(registry, args(1));
		try (Connection first = new Connection(chain); Connection second = new Connection(chain)) {
			first.request("/v1/a");
			await(() -> first.upstream.received().contains("GET /v1/a"), "the first request upstream");

			second.request("/v1/b");
			String refused = second.relayed();

			assertThat(second.upstream.received()).isEmpty();
			assertThat(refused).startsWith("HTTP/1.1 429 Too Many Requests\r\n")
				.contains("Content-Type: text/plain; charset=utf-8\r\n")
				.contains("Retry-After: 7\r\n")
				.contains("Content-Length: " + LIMIT_BODY.length() + "\r\n")
				.contains("Connection: close\r\n")
				.endsWith("\r\n\r\n" + LIMIT_BODY);
			assertThat(inFlight(registry, ROUTE)).isEqualTo(1);
			assertThat(FilterTests.counters(registry)).isEqualTo(Map.of("concurrency.refused ", 1L));

			// the body's end gives the place back
			first.upstream.answer("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
			await(() -> inFlight(registry, ROUTE) == 0, "the first request's end");

			try (Connection third = new Connection(chain)) {
				third.request("/v1/c");
				await(() -> third.upstream.received().contains("GET /v1/c"), "the third request upstream");
			}
		}
	}

	/** Every way a counted request ends gives its place back, once. */
	@Test
	void everyEndOfARequestGivesItsPlaceBack() throws Exception {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		UpstreamFilter chain = chain(registry, args(1));

		try (Connection sized = new Connection(chain)) {
			sized.request("/v1/sized");
			awaitReceived(sized, "/v1/sized");
			sized.upstream.answer("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
			awaitZero(registry, "a body's end");
		}
		try (Connection cut = new Connection(chain)) {
			cut.request("/v1/cut");
			awaitReceived(cut, "/v1/cut");
			cut.upstream.answer("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc");
			cut.upstream.end();
			awaitZero(registry, "a cut body");
		}
		try (Connection bodiless = new Connection(chain)) {
			bodiless.request("/v1/bodiless");
			awaitReceived(bodiless, "/v1/bodiless");
			bodiless.upstream.answer("HTTP/1.1 204 No Content\r\n\r\n");
			awaitZero(registry, "a bodyless response");
		}
		Connection abandoned = new Connection(chain);
		try (abandoned) {
			abandoned.request("/v1/abandoned");
			awaitReceived(abandoned, "/v1/abandoned");
			assertThat(inFlight(registry, ROUTE)).isEqualTo(1);
		}
		awaitZero(registry, "an abandoned exchange");
	}

	/** A later filter's local answer ends the exchange the counted filter took on too. */
	@Test
	void aLaterFiltersLocalAnswerGivesThePlaceBack() throws Exception {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		UpstreamFilterFactory refusing = new UpstreamFilterFactory() {

			@Override
			public String name() {
				return "refusing";
			}

			@Override
			public UpstreamFilter create(Context context) {
				return (request, headers) -> request.path().equals("/refused") ? new Exchange() {

					@Override
					public @Nullable LocalResponse localResponse() {
						return new LocalResponse(403, List.of("Content-Type: text/plain"), new byte[] { 'n', 'o' });
					}

					@Override
					public @Nullable BodyHandler onResponse(int status, Headers headers, boolean bodyless) {
						return null;
					}

				} : null;
			}

		};
		UpstreamFilter chain = Filters.builder()
			.meters(registry)
			.budget(TunnelBudget.unlimited())
			.factories(List.of(refusing))
			.build()
			.forRoute(ROUTE, List.of(use(1), FilterConfig.builder().name("refusing").build()));

		FilterTests.Exchanged refused = FilterTests.exchange(chain, FilterTests.head("GET", "/refused"),
				"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII), 7);

		assertThat(refused.upstream()).isEmpty();
		assertThat(refused.relayed()).startsWith("HTTP/1.1 403 ");
		assertThat(inFlight(registry, ROUTE)).isZero();

		// the place was given back: the next request counts anew
		FilterTests.Exchanged passing = FilterTests.exchange(chain, FilterTests.head("GET", "/passed"),
				"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII), 7);

		assertThat(passing.upstream()).contains("GET /passed");
	}

	/** Only the paths the filter sees are counted. */
	@Test
	void pathsScopeTheLimit() throws Exception {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		UpstreamFilter chain = chain(registry, args(1), List.of("/v1/*"));
		try (Connection other = new Connection(chain);
				Connection alsoOther = new Connection(chain);
				Connection limited = new Connection(chain)) {
			other.request("/other");
			alsoOther.request("/other");
			awaitReceived(other, "/other");
			awaitReceived(alsoOther, "/other");

			limited.request("/v1/a");
			awaitReceived(limited, "/v1/a");
			try (Connection refused = new Connection(chain)) {
				refused.request("/v1/b");
				assertThat(refused.relayed()).startsWith("HTTP/1.1 429 ");
				assertThat(refused.upstream.received()).isEmpty();
			}
		}
	}

	/** The filter of each upstream entry of a route counts in the route's one total. */
	@Test
	void upstreamEntriesOfOneRouteShareItsCount() throws Exception {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		Filters filters = filters(registry);
		// one filter for each of the route's upstream entries, as weights make them
		UpstreamFilter first = filters.forRoute(ROUTE, List.of(use(1)));
		UpstreamFilter second = filters.forRoute(ROUTE, List.of(use(1)));
		try (Connection held = new Connection(first); Connection refused = new Connection(second)) {
			held.request("/v1/a");
			awaitReceived(held, "/v1/a");

			refused.request("/v1/b");
			assertThat(refused.relayed()).startsWith("HTTP/1.1 429 ");
			assertThat(refused.upstream.received()).isEmpty();
			assertThat(inFlight(registry, ROUTE)).isEqualTo(1);
		}
	}

	/** One route's limit is not another's. */
	@Test
	void aSecondRouteHasItsOwnCount() throws Exception {
		SimpleMeterRegistry registry = new SimpleMeterRegistry();
		Filters filters = filters(registry);
		UpstreamFilter a = filters.forRoute("a.test", List.of(use(1)));
		UpstreamFilter b = filters.forRoute("b.test", List.of(use(1)));
		try (Connection a1 = new Connection(a); Connection a2 = new Connection(a); Connection b1 = new Connection(b)) {
			a1.request("/a");
			awaitReceived(a1, "/a");
			a2.request("/a");
			assertThat(a2.relayed()).startsWith("HTTP/1.1 429 ");

			b1.request("/b");
			awaitReceived(b1, "/b");
			assertThat(inFlight(registry, "a.test")).isEqualTo(1);
			assertThat(inFlight(registry, "b.test")).isEqualTo(1);
		}
	}

	/** What stops the client's start: a bad arg, or two uses of one route at odds. */
	@Test
	void argumentsAreCheckedAtTheStart() {
		Map<Map<String, String>, String> invalid = new LinkedHashMap<>();
		invalid.put(Map.of(), "filter concurrency needs max");
		invalid.put(Map.of("max", "0"), "filter concurrency takes a positive max, not 0");
		invalid.put(Map.of("max", "two"), "filter concurrency takes a positive max, not two");
		invalid.put(Map.of("max", "1", "retry-after", "0"),
				"filter concurrency takes a positive retry-after in seconds, not 0");
		invalid.put(Map.of("max", "1", "timeout", "1"), "filter concurrency takes no argument timeout");
		invalid.forEach((args,
				message) -> assertThatThrownBy(
						() -> filters(new SimpleMeterRegistry()).forRoute(ROUTE, List.of(use(args))))
					.as(args.toString())
					.isInstanceOf(IllegalArgumentException.class)
					.hasMessage(message));

		Filters filters = filters(new SimpleMeterRegistry());
		filters.forRoute(ROUTE, List.of(use(2)));
		// the same limit twice, one for each of the route's upstream entries
		filters.forRoute(ROUTE, List.of(use(2)));
		assertThatThrownBy(() -> filters.forRoute(ROUTE, List.of(use(3)))).isInstanceOf(IllegalArgumentException.class)
			.hasMessage("filter concurrency on route route.test is given max 2 and 3: a route has one limit");
	}

	private static UpstreamFilter chain(SimpleMeterRegistry registry, Map<String, String> args) {
		return filters(registry).forRoute(ROUTE, List.of(use(args)));
	}

	private static UpstreamFilter chain(SimpleMeterRegistry registry, Map<String, String> args, List<String> paths) {
		return filters(registry).forRoute(ROUTE, List.of(use(args, paths)));
	}

	private static Filters filters(SimpleMeterRegistry registry) {
		return Filters.builder().meters(registry).budget(TunnelBudget.unlimited()).build();
	}

	private static Map<String, String> args(int max) {
		return Map.of("max", Integer.toString(max), "retry-after", "7");
	}

	private static FilterConfig use(Map<String, String> args) {
		return FilterConfig.builder().name(ConcurrencyFilter.NAME).args(args).build();
	}

	private static FilterConfig use(int max) {
		return use(args(max));
	}

	private static FilterConfig use(Map<String, String> args, List<String> paths) {
		return FilterConfig.builder().name(ConcurrencyFilter.NAME).args(args).paths(paths).build();
	}

	private static double inFlight(SimpleMeterRegistry registry, String route) {
		return registry.get("sluice.client.filter.concurrency.in.flight").tag("route", route).gauge().value();
	}

	private static void awaitReceived(Connection connection, String target) throws InterruptedException {
		await(() -> connection.upstream.received().contains(" " + target + " "), "a request upstream");
	}

	private static void awaitZero(SimpleMeterRegistry registry, String what) throws InterruptedException {
		await(() -> inFlight(registry, ROUTE) == 0, what);
	}

	private static void await(BooleanSupplier condition, String what) throws InterruptedException {
		long deadline = System.nanoTime() + TIMEOUT.toNanos();
		while (!condition.getAsBoolean()) {
			if (System.nanoTime() > deadline) {
				fail("timed out waiting for " + what);
			}
			Thread.sleep(10);
		}
	}

	/** One connection of the route: its request heads, and the responses relayed. */
	private static final class Connection implements AutoCloseable {

		private final FilterTests.BlockingUpstream upstream = new FilterTests.BlockingUpstream();

		private final UpstreamFilterPipe pipe;

		private final CompletableFuture<String> relayed = new CompletableFuture<>();

		Connection(UpstreamFilter filter) {
			this.pipe = FilterTests.pipe(this.upstream, filter);
			Thread.ofVirtual().start(() -> {
				try {
					this.relayed.complete(new String(this.pipe.source().readAllBytes(), StandardCharsets.ISO_8859_1));
				}
				catch (IOException e) {
					this.relayed.completeExceptionally(e);
				}
			});
		}

		void request(String target) throws IOException {
			this.pipe.sink().write(FilterTests.head("GET", target).getBytes(StandardCharsets.ISO_8859_1));
		}

		String relayed() throws Exception {
			return this.relayed.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
		}

		@Override
		public void close() throws Exception {
			this.pipe.close();
		}

	}

}
