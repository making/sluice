package am.ik.sluice.client.usage;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

import am.ik.sluice.client.gemfire.GemfireCluster;
import am.ik.sluice.client.gemfire.GemfireSettings;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The {@code llm-usage} filter's sink, chosen by {@code sluice.client.llm-usage.sink}.
 * The GemFire sink's threads start with the context and stop within the grace; nothing
 * waits for the cluster.
 */
@Configuration(proxyBeanMethods = false)
class LlmUsageConfiguration {

	@Bean
	LlmUsageSink llmUsageSink(LlmUsageProperties properties, MeterRegistry meters) {
		switch (properties.sink()) {
			case "none":
				return LlmUsageSink.none();
			case "gemfire":
				return gemfire(properties, meters);
			default:
				throw new IllegalArgumentException(
						"sluice.client.llm-usage.sink is " + properties.sink() + ": none or gemfire");
		}
	}

	private static LlmUsageSink gemfire(LlmUsageProperties properties, MeterRegistry meters) {
		LlmUsageProperties.Gemfire gemfire = Objects.requireNonNull(properties.gemfire(),
				"sluice.client.llm-usage.gemfire is required when sink=gemfire");
		GemfireSettings.Tls tls = gemfire.caPem() == null && gemfire.certPem() == null && gemfire.serverName() == null
				? null : new GemfireSettings.Tls(path(gemfire.caPem()), path(gemfire.certPem()), path(gemfire.keyPem()),
						gemfire.serverName());
		GemfireSettings settings = GemfireSettings.builder()
			.label("llm-usage")
			.servers(gemfire.servers())
			.locators(gemfire.locators())
			.tls(tls)
			.token(gemfire.token())
			.timeout(gemfire.timeout())
			.build();
		GemfireUsageSink sink = new GemfireUsageSink(GemfireCluster.open(settings), properties.detailRegion(),
				properties.dailyRegion(), properties.detail());
		return new LlmUsageRecorder(sink, properties.queueSize(), properties.maxAge(), properties.maxAttempts(),
				meters);
	}

	private static @org.jspecify.annotations.Nullable Path path(@org.jspecify.annotations.Nullable String value) {
		return value == null ? null : Path.of(value);
	}

	@Bean
	SmartLifecycle llmUsageSinkLifecycle(LlmUsageSink sink, LlmUsageProperties properties) {
		Duration grace = properties.grace();
		return new SmartLifecycle() {

			private volatile boolean running;

			@Override
			public void start() {
				sink.start();
				this.running = true;
			}

			@Override
			public void stop() {
				sink.stop(grace);
				this.running = false;
			}

			@Override
			public boolean isRunning() {
				return this.running;
			}

			@Override
			public int getPhase() {
				// starts first, stops last: the tunnel's shutdown never waits on it
				return Integer.MIN_VALUE;
			}

		};
	}

}
