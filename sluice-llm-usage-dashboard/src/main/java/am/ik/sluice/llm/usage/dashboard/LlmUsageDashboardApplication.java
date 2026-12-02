package am.ik.sluice.llm.usage.dashboard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * A read-only view of the {@code llm-usage} GemFire for gRPC regions: totals and trends
 * by route, model and client. It queries the cluster directly; no tunnel, no sluice
 * server.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class LlmUsageDashboardApplication {

	public static void main(String[] args) {
		SpringApplication.run(LlmUsageDashboardApplication.class, args);
	}

}
