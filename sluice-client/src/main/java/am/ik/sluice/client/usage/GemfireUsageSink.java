package am.ik.sluice.client.usage;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import am.ik.sluice.client.gemfire.GemfireCluster;
import am.ik.sluice.client.gemfire.GemfireException;
import am.ik.sluice.usage.v1.proto.DailyUsage;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;

/**
 * The sink's batches into a GemFire for gRPC cluster: the detail region gets a
 * {@code Put} per record (a resend is the same Put, so a retry is idempotent), and the
 * daily region a compare-and-swap aggregate per client, boot, day, route, API and model.
 * The batch's numbers apply only while they move {@code last_seq} forward, so a batch
 * retried after it was partly written is applied once.
 * <p>
 * The two message types never share a region: OQL resolves a field path across a whole
 * region, so a mixed region's sums are wrong.
 */
public final class GemfireUsageSink implements LlmUsageRecorder.BatchWriter, AutoCloseable {

	/** The detail records' default region, expired by a TTL the cluster sets. */
	public static final String DETAIL_REGION = "sluice_llm_usage";

	/** The daily aggregates' default region, kept. */
	public static final String DAILY_REGION = "sluice_llm_usage_daily";

	/** The attempts a daily aggregate's swap makes before the batch fails. */
	private static final int CAS_ATTEMPTS = 10;

	private final GemfireCluster cluster;

	private final String detailRegion;

	private final String dailyRegion;

	private final boolean detail;

	public GemfireUsageSink(GemfireCluster cluster, String detailRegion, String dailyRegion, boolean detail) {
		this.cluster = cluster;
		this.detailRegion = detailRegion;
		this.dailyRegion = dailyRegion;
		this.detail = detail;
	}

	@Override
	public void write(String bootId, List<LlmUsageRecorder.Entry> entries) throws GemfireException {
		if (this.detail) {
			List<GemfireCluster.AnyEntry> records = new ArrayList<>(entries.size());
			for (LlmUsageRecorder.Entry entry : entries) {
				records.add(new GemfireCluster.AnyEntry(detailKey(entry.record(), bootId, entry.seq()),
						Any.pack(record(entry.record()))));
			}
			this.cluster.putAll(this.detailRegion, records);
		}
		Map<DayKey, DayBatch> days = new LinkedHashMap<>();
		for (LlmUsageRecorder.Entry entry : entries) {
			DayKey key = DayKey.of(entry.record(), bootId);
			days.computeIfAbsent(key, ignored -> new DayBatch()).add(entry.record(), entry.seq());
		}
		for (Map.Entry<DayKey, DayBatch> day : days.entrySet()) {
			apply(day.getKey(), day.getValue());
		}
	}

	/** The detail key: {@code v1|client|boot|seq}. */
	static String detailKey(LlmUsageRecord record, String bootId, long seq) {
		return "v1|" + escape(record.clientId()) + "|" + escape(bootId) + "|" + seq;
	}

	/** The daily key: {@code v1|client|boot|day|route|api|model}. */
	static String dailyKey(DayKey key) {
		return "v1|" + escape(key.clientId()) + "|" + escape(key.bootId()) + "|" + escape(key.day()) + "|"
				+ escape(key.route()) + "|" + escape(key.api()) + "|" + escape(key.model());
	}

	private void apply(DayKey key, DayBatch batch) throws GemfireException {
		String dailyKey = dailyKey(key);
		for (int attempt = 0; attempt < CAS_ATTEMPTS; attempt++) {
			Optional<Any> current = this.cluster.get(this.dailyRegion, dailyKey);
			if (current.isEmpty()) {
				DailyUsage created = batch.start(key);
				if (this.cluster.putIfAbsent(this.dailyRegion, dailyKey, Any.pack(created))) {
					return;
				}
				continue;
			}
			DailyUsage existing = parse(current.get());
			if (batch.maxSeq <= existing.getLastSeq()) {
				return;
			}
			DailyUsage merged = batch.merge(existing);
			if (this.cluster.replaceIf(this.dailyRegion, dailyKey, current.get(), Any.pack(merged))) {
				return;
			}
		}
		throw new GemfireException("the daily aggregate " + dailyKey + " did not settle");
	}

	private static DailyUsage parse(Any any) throws GemfireException {
		try {
			return DailyUsage.parseFrom(any.getValue());
		}
		catch (InvalidProtocolBufferException e) {
			throw new GemfireException("the daily aggregate is no DailyUsage: " + e.getMessage(), e);
		}
	}

	private static am.ik.sluice.usage.v1.proto.LlmUsageRecord record(LlmUsageRecord record) {
		return am.ik.sluice.usage.v1.proto.LlmUsageRecord.newBuilder()
			.setClientId(record.clientId())
			.setRequestId(record.requestId())
			.setStartedAt(record.startedAt())
			.setEndedAt(record.endedAt())
			.setDurationMs(record.durationMs())
			.setRoute(record.route())
			.setApi(record.api())
			.setModel(record.model())
			.setStream(record.stream())
			.setOutcome(record.outcome())
			.setStatus(record.status())
			.setPath(record.path())
			.setInputTokens(record.inputTokens())
			.setOutputTokens(record.outputTokens())
			.setCacheReadTokens(record.cacheReadTokens())
			.setCacheCreationTokens(record.cacheCreationTokens())
			.setCredential(record.credential())
			.build();
	}

	@Override
	public void close() {
		this.cluster.close();
	}

	/** A day's per-client, boot, day, route, API and model key. */
	public record DayKey(String clientId, String bootId, String day, String route, String api, String model) {

		static DayKey of(LlmUsageRecord record, String bootId) {
			String day = Instant.ofEpochMilli(record.startedAt()).atZone(ZoneOffset.UTC).toLocalDate().toString();
			return new DayKey(record.clientId(), bootId, day, record.route(), record.api(), record.model());
		}

	}

	/** One batch's numbers for one day key. */
	static final class DayBatch {

		private long requests;

		private long errors;

		private long input;

		private long output;

		private long cacheRead;

		private long cacheCreation;

		private long maxSeq;

		void add(LlmUsageRecord record, long seq) {
			this.requests++;
			if (record.outcome().equals("error") || record.outcome().startsWith("status_")) {
				this.errors++;
			}
			this.input += record.inputTokens();
			this.output += record.outputTokens();
			this.cacheRead += record.cacheReadTokens();
			this.cacheCreation += record.cacheCreationTokens();
			this.maxSeq = Math.max(this.maxSeq, seq);
		}

		DailyUsage start(DayKey key) {
			return merge(DailyUsage.newBuilder()
				.setClientId(key.clientId())
				.setBootId(key.bootId())
				.setDay(key.day())
				.setRoute(key.route())
				.setApi(key.api())
				.setModel(key.model()));
		}

		DailyUsage merge(DailyUsage existing) {
			return merge(existing.toBuilder());
		}

		private DailyUsage merge(DailyUsage.Builder usage) {
			return usage.setRequests(usage.getRequests() + this.requests)
				.setErrors(usage.getErrors() + this.errors)
				.setInputTokens(usage.getInputTokens() + this.input)
				.setOutputTokens(usage.getOutputTokens() + this.output)
				.setCacheReadTokens(usage.getCacheReadTokens() + this.cacheRead)
				.setCacheCreationTokens(usage.getCacheCreationTokens() + this.cacheCreation)
				.setLastSeq(Math.max(usage.getLastSeq(), this.maxSeq))
				.setUpdatedAt(System.currentTimeMillis())
				.build();
		}

	}

	/**
	 * A {@code |} and a {@code \} in a key part, escaped so no part reaches another's.
	 */
	static String escape(String value) {
		return value.replace("\\", "\\\\").replace("|", "\\|");
	}

}
