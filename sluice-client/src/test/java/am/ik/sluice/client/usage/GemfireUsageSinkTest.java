package am.ik.sluice.client.usage;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import am.ik.sluice.client.gemfire.GemfireCluster;
import am.ik.sluice.client.gemfire.GemfireException;
import am.ik.sluice.client.gemfire.GemfireSettings;
import am.ik.sluice.client.gemfire.MockGemfireServer;
import am.ik.sluice.usage.v1.proto.DailyUsage;
import com.google.protobuf.Any;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The batches into a GemFire service in process: the detail entries, the daily
 * aggregate's compare-and-swap, and the resend that must apply a batch once.
 */
class GemfireUsageSinkTest {

	private static final long STARTED = Instant.parse("2026-12-02T10:00:00Z").toEpochMilli();

	private static GemfireCluster cluster(MockGemfireServer server) {
		return GemfireCluster.open(GemfireSettings.builder()
			.label("test")
			.servers(List.of(server.address()))
			.timeout(Duration.ofSeconds(5))
			.build());
	}

	private static LlmUsageRecord record(String model, String outcome, long input, long output, long startedAt) {
		return new LlmUsageRecord("client", "request", startedAt, startedAt + 5, 5, "route", "openai", model, false,
				outcome, 200, "/v1/chat/completions", input, output, 0, 0, "");
	}

	private static DailyUsage daily(MockGemfireServer server, String key) throws Exception {
		Any stored = java.util.Objects.requireNonNull(server.region(GemfireUsageSink.DAILY_REGION).get(key));
		return DailyUsage.parseFrom(stored.getValue());
	}

	@Test
	void theBatchWritesTheDetailAndTheDailyAggregateOnce() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer(GemfireUsageSink.DETAIL_REGION,
				GemfireUsageSink.DAILY_REGION); GemfireCluster cluster = cluster(server)) {
			GemfireUsageSink sink = new GemfireUsageSink(cluster, GemfireUsageSink.DETAIL_REGION,
					GemfireUsageSink.DAILY_REGION, true);
			List<LlmUsageRecorder.Entry> batch = List.of(
					new LlmUsageRecorder.Entry(record("gpt", "complete", 10, 5, STARTED), 1),
					new LlmUsageRecorder.Entry(record("gpt", "error", 3, 0, STARTED), 2));

			sink.write("boot", batch);
			assertThat(server.region(GemfireUsageSink.DETAIL_REGION)).hasSize(2);
			// a resend after a lost answer: the same puts, the aggregate applied once
			sink.write("boot", batch);

			assertThat(server.region(GemfireUsageSink.DETAIL_REGION)).hasSize(2);
			String key = "v1|client|boot|2026-12-02|route|openai|gpt";
			assertThat(server.region(GemfireUsageSink.DAILY_REGION)).containsOnlyKeys(key);
			DailyUsage usage = daily(server, key);
			assertThat(usage.getRequests()).isEqualTo(2);
			assertThat(usage.getErrors()).isEqualTo(1);
			assertThat(usage.getInputTokens()).isEqualTo(13);
			assertThat(usage.getOutputTokens()).isEqualTo(5);
			assertThat(usage.getLastSeq()).isEqualTo(2);
		}
	}

	@Test
	void aLaterBatchAddsToTheAggregate() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer(GemfireUsageSink.DETAIL_REGION,
				GemfireUsageSink.DAILY_REGION); GemfireCluster cluster = cluster(server)) {
			GemfireUsageSink sink = new GemfireUsageSink(cluster, GemfireUsageSink.DETAIL_REGION,
					GemfireUsageSink.DAILY_REGION, false);
			sink.write("boot", List.of(new LlmUsageRecorder.Entry(record("m", "complete", 1, 2, STARTED), 1)));
			sink.write("boot", List.of(new LlmUsageRecorder.Entry(record("m", "complete", 3, 4, STARTED), 2)));

			// detail off: the daily aggregate is all there is
			assertThat(server.region(GemfireUsageSink.DETAIL_REGION)).isEmpty();
			DailyUsage usage = daily(server, "v1|client|boot|2026-12-02|route|openai|m");
			assertThat(usage.getRequests()).isEqualTo(2);
			assertThat(usage.getInputTokens()).isEqualTo(4);
			assertThat(usage.getOutputTokens()).isEqualTo(6);
			assertThat(usage.getLastSeq()).isEqualTo(2);
		}
	}

	@Test
	void aStaleBatchIsIgnoredByTheSequence() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer(GemfireUsageSink.DETAIL_REGION,
				GemfireUsageSink.DAILY_REGION); GemfireCluster cluster = cluster(server)) {
			GemfireUsageSink sink = new GemfireUsageSink(cluster, GemfireUsageSink.DETAIL_REGION,
					GemfireUsageSink.DAILY_REGION, true);
			sink.write("boot", List.of(new LlmUsageRecorder.Entry(record("m", "complete", 1, 0, STARTED), 2)));
			// the same key's older batch, applied later: last_seq already moved past it
			sink.write("boot", List.of(new LlmUsageRecorder.Entry(record("m", "complete", 100, 0, STARTED), 1)));

			DailyUsage usage = daily(server, "v1|client|boot|2026-12-02|route|openai|m");
			assertThat(usage.getRequests()).isEqualTo(1);
			assertThat(usage.getInputTokens()).isEqualTo(1);
			assertThat(usage.getLastSeq()).isEqualTo(2);
		}
	}

	@Test
	void differentBootsKeepTheirOwnKeys() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer(GemfireUsageSink.DETAIL_REGION,
				GemfireUsageSink.DAILY_REGION); GemfireCluster cluster = cluster(server)) {
			GemfireUsageSink sink = new GemfireUsageSink(cluster, GemfireUsageSink.DETAIL_REGION,
					GemfireUsageSink.DAILY_REGION, false);
			sink.write("one", List.of(new LlmUsageRecorder.Entry(record("m", "complete", 1, 0, STARTED), 1)));
			sink.write("two", List.of(new LlmUsageRecorder.Entry(record("m", "complete", 2, 0, STARTED), 1)));

			assertThat(server.region(GemfireUsageSink.DAILY_REGION))
				.containsOnlyKeys("v1|client|one|2026-12-02|route|openai|m", "v1|client|two|2026-12-02|route|openai|m");
		}
	}

	@Test
	void aMissingRegionFailsTheBatch() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer(GemfireUsageSink.DAILY_REGION);
				GemfireCluster cluster = cluster(server)) {
			GemfireUsageSink sink = new GemfireUsageSink(cluster, "absent", GemfireUsageSink.DAILY_REGION, true);
			assertThatThrownBy(() -> sink.write("boot",
					List.of(new LlmUsageRecorder.Entry(record("m", "complete", 1, 0, STARTED), 1))))
				.isInstanceOf(GemfireException.class)
				.hasMessageContaining("FAILED_PRECONDITION");
		}
	}

	@Test
	void aKeyPartIsEscaped() {
		assertThat(GemfireUsageSink.escape("a|b\\c")).isEqualTo("a\\|b\\\\c");
		assertThat(GemfireUsageSink.detailKey(record("m", "complete", 0, 0, STARTED), "boot|1", 7))
			.isEqualTo("v1|client|boot\\|1|7");
	}

}
