package am.ik.sluice.llm.usage.dashboard.config;

import java.nio.file.Path;
import java.util.Objects;

import am.ik.sluice.gemfire.GemfireCluster;
import am.ik.sluice.gemfire.GemfireSettings;
import am.ik.sluice.llm.usage.dashboard.usage.GemfireUsageReader;
import am.ik.sluice.llm.usage.dashboard.usage.UsageReader;
import org.jspecify.annotations.Nullable;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The one client of the cluster. Opening it waits for nothing: a cluster that is down
 * makes each view render its unreachable state instead.
 */
@Configuration(proxyBeanMethods = false)
class GemfireConfiguration {

	@Bean(destroyMethod = "close")
	GemfireCluster gemfireCluster(LlmUsageProperties properties) {
		LlmUsageProperties.Gemfire gemfire = Objects.requireNonNull(properties.gemfire(),
				"sluice.llm-usage.gemfire is required (locators or servers, and the TLS material)");
		GemfireSettings.Tls tls = gemfire.caPem() == null && gemfire.certPem() == null && gemfire.serverName() == null
				? null : new GemfireSettings.Tls(path(gemfire.caPem()), path(gemfire.certPem()), path(gemfire.keyPem()),
						gemfire.serverName());
		GemfireSettings settings = GemfireSettings.builder()
			.label("usage-dashboard")
			.servers(gemfire.servers())
			.locators(gemfire.locators())
			.tls(tls)
			.token(gemfire.token())
			.timeout(gemfire.timeout())
			.build();
		return GemfireCluster.open(settings);
	}

	@Bean
	UsageReader usageReader(GemfireCluster cluster, LlmUsageProperties properties) {
		return new GemfireUsageReader(cluster, properties.dailyRegion(), properties.detailRegion());
	}

	private static @Nullable Path path(@Nullable String value) {
		return value == null ? null : Path.of(value);
	}

}
