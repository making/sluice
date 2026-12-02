package am.ik.sluice.llm.usage.dashboard.web;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Mustache reads the model reflectively, and a native image only knows the types
 * reflect-config.json names: a view record missing there renders nothing in the native
 * image while every JVM rendering test still passes.
 */
class NativeReflectionMetadataTest {

	@Test
	void everyViewRecordIsRegisteredForReflection() throws IOException {
		String metadata;
		try (InputStream stream = getClass().getClassLoader()
			.getResourceAsStream("META-INF/native-image/am.ik.sluice/sluice-llm-usage-dashboard/reflect-config.json")) {
			assertThat(stream).isNotNull();
			metadata = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
		}
		List<String> records = Arrays.stream(DashboardView.class.getDeclaredClasses())
			.filter(Class::isRecord)
			.filter(c -> Modifier.isPublic(c.getModifiers()))
			.map(Class::getName)
			.toList();
		assertThat(records).isNotEmpty();
		assertThat(records).allSatisfy(name -> assertThat(metadata).contains("\"" + name + "\""));
	}

}
