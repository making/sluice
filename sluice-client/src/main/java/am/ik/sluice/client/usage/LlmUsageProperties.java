package am.ik.sluice.client.usage;

import java.time.Duration;
import java.util.List;

import org.jspecify.annotations.Nullable;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Where the {@code llm-usage} filter's records go.
 *
 * @param sink {@code none} (the default: the counters only) or {@code gemfire}
 * @param queueSize the most records held waiting for the sink
 * @param maxAge the oldest a failed batch may be retried
 * @param maxAttempts the most times a failed batch is retried
 * @param grace how long stopping waits for the queue to drain
 * @param detailRegion the region the per-request records go to
 * @param dailyRegion the region the daily aggregates go to
 * @param detail whether the per-request records are kept (the daily aggregates always
 * are)
 * @param gemfire how the cluster is reached; required when {@code sink=gemfire}
 */
@ConfigurationProperties("sluice.client.llm-usage")
public record LlmUsageProperties(@DefaultValue("none") String sink, @DefaultValue("4096") int queueSize,
		@DefaultValue("60s") Duration maxAge, @DefaultValue("10") int maxAttempts, @DefaultValue("5s") Duration grace,
		@DefaultValue(GemfireUsageSink.DETAIL_REGION) String detailRegion,
		@DefaultValue(GemfireUsageSink.DAILY_REGION) String dailyRegion, @DefaultValue("true") boolean detail,
		@Nullable Gemfire gemfire) {

	public LlmUsageProperties {
		sink = sink == null ? "none" : sink.trim().toLowerCase(java.util.Locale.ROOT);
		queueSize = Math.max(1, queueSize);
		maxAttempts = Math.max(1, maxAttempts);
	}

	/**
	 * The GemFire for gRPC cluster.
	 *
	 * @param locators {@code host:port} of the locators naming the servers by xDS, tried
	 * in order; empty when the servers are given
	 * @param servers {@code host:port} of the servers, when no locator is given
	 * @param caPem the CA of their certificates (a PEM file); null for the system's roots
	 * @param certPem the client certificate (a PEM file), with {@code keyPem}: mTLS
	 * @param keyPem the client key (a PEM file)
	 * @param serverName the name verified in the certificates and sent as SNI; null for
	 * each address's host
	 * @param token sent as {@code authorization: Bearer <token>}
	 * @param timeout the bound on each call, and on a discovery's first answer
	 */
	public record Gemfire(@DefaultValue List<String> locators, @DefaultValue List<String> servers,
			@Nullable String caPem, @Nullable String certPem, @Nullable String keyPem, @Nullable String serverName,
			@Nullable String token, @DefaultValue("5s") Duration timeout) {

		public Gemfire {
			locators = locators == null ? List.of() : List.copyOf(locators);
			servers = servers == null ? List.of() : List.copyOf(servers);
		}

	}

}
