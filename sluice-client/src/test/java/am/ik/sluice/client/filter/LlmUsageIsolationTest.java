package am.ik.sluice.client.filter;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;

import am.ik.sluice.client.config.FilterConfig;
import am.ik.sluice.client.gemfire.GemfireCluster;
import am.ik.sluice.client.gemfire.GemfireSettings;
import am.ik.sluice.client.usage.GemfireUsageSink;
import am.ik.sluice.client.usage.LlmUsageRecorder;
import am.ik.sluice.tunnel.TunnelBudget;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GemFire being down has no effect on the tunnel: the exchange relays as it does without
 * the sink, the queue stays at its bound, the drops are counted, and stopping waits no
 * longer than its grace.
 */
class LlmUsageIsolationTest {

	private static int closedPort() throws IOException {
		try (ServerSocket socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	@Test
	void anUnreachableClusterDoesNotChangeTheRelay() throws Exception {
		SimpleMeterRegistry meters = new SimpleMeterRegistry();
		long opened = System.nanoTime();
		GemfireCluster cluster = GemfireCluster.open(GemfireSettings.builder()
			.label("test")
			.servers(List.of("127.0.0.1:" + closedPort()))
			.timeout(Duration.ofSeconds(1))
			.build());
		long opening = Duration.ofNanos(System.nanoTime() - opened).toMillis();
		LlmUsageRecorder sink = new LlmUsageRecorder(
				new GemfireUsageSink(cluster, GemfireUsageSink.DETAIL_REGION, GemfireUsageSink.DAILY_REGION, true), 2,
				Duration.ofSeconds(30), 10, meters);
		sink.start();
		try {
			UpstreamFilter filter = Filters.builder()
				.meters(meters)
				.budget(TunnelBudget.unlimited())
				.llmUsageSink(sink)
				.clientId("client-1")
				.build()
				.forRoute("route.test.r", List.of(FilterConfig.builder().name(LlmUsageFilter.NAME).build()));
			String body = "{\"model\":\"gpt\",\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4}}";
			String response = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
					+ body.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + "\r\n\r\n" + body;
			String relayed = FilterTests.relayed(filter, "POST", "/v1/chat/completions", response, 7);
			assertThat(relayed).isEqualTo(FilterTests.latin1(response));

			// the sink's store is unreachable: the records queue, then drop
			for (int i = 0; i < 20; i++) {
				FilterTests.relayed(filter, "POST", "/v1/chat/completions", response, 7);
			}
			eventually(() -> dropped(meters) > 0);
			assertThat(opening).isLessThan(2000);
		}
		finally {
			long stopped = System.nanoTime();
			sink.stop(Duration.ofMillis(200));
			assertThat(Duration.ofNanos(System.nanoTime() - stopped).toMillis()).isLessThan(2000);
			cluster.close();
		}
	}

	private static double dropped(SimpleMeterRegistry meters) {
		return meters.find("sluice.client.llm.usage.dropped").counters().stream().mapToDouble(Counter::count).sum();
	}

	private static void eventually(java.util.function.BooleanSupplier condition) throws InterruptedException {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (!condition.getAsBoolean()) {
			if (System.nanoTime() > deadline) {
				throw new AssertionError("the condition did not hold");
			}
			Thread.sleep(20);
		}
	}

}
