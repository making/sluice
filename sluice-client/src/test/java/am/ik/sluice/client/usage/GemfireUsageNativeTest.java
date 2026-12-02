package am.ik.sluice.client.usage;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import am.ik.sluice.client.gemfire.GemfireCluster;
import am.ik.sluice.client.gemfire.GemfireSettings;
import am.ik.sluice.gemfire.v1.proto.QueryValue;
import am.ik.sluice.gemfire.v1.proto.Value;
import am.ik.sluice.usage.v1.proto.DailyUsage;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The sink against a real GemFire for gRPC cluster, through a locator's xDS and mTLS: the
 * detail puts, the daily compare-and-swap and an OQL aggregate. It runs where the cluster
 * is configured in the environment, and skips otherwise (the CI runs no cluster):
 *
 * <pre>
 * SLUICE_GEMFIRE_VERIFY_LOCATOR=host:port   (the locator's gRPC port)
 * SLUICE_GEMFIRE_VERIFY_CA=ca.pem
 * SLUICE_GEMFIRE_VERIFY_CERT=cert.pem
 * SLUICE_GEMFIRE_VERIFY_KEY=key.pem
 * SLUICE_GEMFIRE_VERIFY_DETAIL_REGION=sluice-llm-native          (default)
 * SLUICE_GEMFIRE_VERIFY_DAILY_REGION=sluice-llm-native-daily     (default)
 * </pre>
 *
 * The regions and the usage descriptor must exist; the test creates nothing and removes
 * nothing.
 */
class GemfireUsageNativeTest {

	private static final long STARTED = Instant.parse("2026-12-02T10:00:00Z").toEpochMilli();

	private static String env(String name) {
		return System.getenv(name);
	}

	@Test
	void theSinkWritesTheDetailAndTheDailyAggregateThroughXds() throws Exception {
		String locator = env("SLUICE_GEMFIRE_VERIFY_LOCATOR");
		String ca = env("SLUICE_GEMFIRE_VERIFY_CA");
		String cert = env("SLUICE_GEMFIRE_VERIFY_CERT");
		String key = env("SLUICE_GEMFIRE_VERIFY_KEY");
		Assumptions.assumeTrue(locator != null && ca != null && cert != null && key != null,
				"SLUICE_GEMFIRE_VERIFY_* is not set: no cluster to check against");
		String detailRegion = Objects.requireNonNullElse(env("SLUICE_GEMFIRE_VERIFY_DETAIL_REGION"),
				"sluice-llm-native");
		String dailyRegion = Objects.requireNonNullElse(env("SLUICE_GEMFIRE_VERIFY_DAILY_REGION"),
				"sluice-llm-native-daily");
		String client = "native-" + UUID.randomUUID();
		String boot = "boot-" + UUID.randomUUID();

		GemfireSettings settings = GemfireSettings.builder()
			.label("native")
			.locators(List.of(locator))
			.tls(new GemfireSettings.Tls(Path.of(ca), Path.of(cert), Path.of(key), null))
			.timeout(Duration.ofSeconds(10))
			.build();
		try (GemfireCluster cluster = GemfireCluster.open(settings)) {
			GemfireUsageSink sink = new GemfireUsageSink(cluster, detailRegion, dailyRegion, true);
			List<LlmUsageRecorder.Entry> batch = List.of(
					new LlmUsageRecorder.Entry(record(client, "openai", "gpt", "complete", 10, 5), 1),
					new LlmUsageRecorder.Entry(record(client, "openai", "gpt", "error", 3, 0), 2),
					new LlmUsageRecorder.Entry(record(client, "anthropic", "claude", "complete", 7, 2), 3));

			long before = cluster.entryCount(detailRegion);
			sink.write(boot, batch);
			sink.write(boot, batch);
			assertThat(cluster.entryCount(detailRegion)).isEqualTo(before + 3);

			DailyUsage gpt = daily(cluster, dailyRegion,
					"v1|" + client + "|" + boot + "|2026-12-02|route-native|openai|gpt");
			assertThat(gpt.getRequests()).isEqualTo(2);
			assertThat(gpt.getErrors()).isEqualTo(1);
			assertThat(gpt.getInputTokens()).isEqualTo(13);
			assertThat(gpt.getOutputTokens()).isEqualTo(5);
			assertThat(gpt.getLastSeq()).isEqualTo(2);
			DailyUsage claude = daily(cluster, dailyRegion,
					"v1|" + client + "|" + boot + "|2026-12-02|route-native|anthropic|claude");
			assertThat(claude.getRequests()).isEqualTo(1);
			assertThat(claude.getInputTokens()).isEqualTo(7);

			GemfireCluster.QueryRows rows = cluster.query("""
					SELECT d.model AS model, SUM(d.requests) AS requests, SUM(d.input_tokens) AS input
					FROM /%s d WHERE d.day = $1 AND d.client_id = $2
					GROUP BY d.model""".formatted(dailyRegion), List
				.of(Value.newBuilder().setString("2026-12-02").build(), Value.newBuilder().setString(client).build()));
			assertThat(rows.fieldNames()).containsExactly("model", "requests", "input");
			assertThat(rows.rows()).hasSize(2);
			long requests = rows.rows().stream().mapToLong(row -> number(row.get(1))).sum();
			long input = rows.rows().stream().mapToLong(row -> number(row.get(2))).sum();
			assertThat(requests).isEqualTo(3);
			assertThat(input).isEqualTo(20);
		}
	}

	private static LlmUsageRecord record(String client, String api, String model, String outcome, long input,
			long output) {
		return new LlmUsageRecord(client, "req-" + UUID.randomUUID(), STARTED, STARTED + 5, 5, "route-native", api,
				model, false, outcome, 200, "/v1/chat/completions", input, output, 0, 0, "");
	}

	private static DailyUsage daily(GemfireCluster cluster, String region, String key) throws Exception {
		return DailyUsage.parseFrom(
				cluster.get(region, key).orElseThrow(() -> new AssertionError("no daily aggregate " + key)).getValue());
	}

	private static long number(QueryValue value) {
		return switch (value.getValueValueCase()) {
			case INT32 -> value.getInt32();
			case INT64 -> value.getInt64();
			case DOUBLE -> (long) value.getDouble();
			default -> throw new AssertionError("unexpected aggregate " + value.getValueValueCase());
		};
	}

}
