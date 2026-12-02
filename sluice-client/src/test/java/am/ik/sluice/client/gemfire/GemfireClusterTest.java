package am.ik.sluice.client.gemfire;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import am.ik.sluice.gemfire.v1.proto.QueryValue;
import com.google.protobuf.Any;
import com.google.protobuf.StringValue;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The calls round the servers, the failover, the swaps, the streams and the queries,
 * against a service in process; and the locator's xDS naming the servers.
 */
class GemfireClusterTest {

	private static GemfireSettings servers(String... addresses) {
		return GemfireSettings.builder()
			.label("test")
			.servers(List.of(addresses))
			.timeout(Duration.ofSeconds(5))
			.build();
	}

	private static GemfireSettings locators(String... addresses) {
		return GemfireSettings.builder()
			.label("test")
			.locators(List.of(addresses))
			.timeout(Duration.ofSeconds(5))
			.build();
	}

	private static Any any(String value) {
		return Any.pack(StringValue.of(value));
	}

	private static String value(Optional<Any> any) throws Exception {
		return any.orElseThrow().unpack(StringValue.class).getValue();
	}

	private static int closedPort() throws IOException {
		try (ServerSocket socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	@Test
	void callsGoRoundTheServersAndFailOverToAnother() throws Exception {
		try (MockGemfireServer one = new MockGemfireServer("r"); MockGemfireServer two = new MockGemfireServer("r")) {
			one.region("r").put("k", any("one"));
			two.region("r").put("k", any("two"));
			one.unavailable(true);
			try (GemfireCluster cluster = GemfireCluster.open(servers(one.address(), two.address()))) {
				// the unavailable one fails over; the other answers
				assertThat(value(cluster.get("r", "k"))).isEqualTo("two");
				assertThat(one.failures()).isGreaterThan(0);
			}
		}
	}

	@Test
	void everyCallStartsAtTheNextServer() throws Exception {
		try (MockGemfireServer one = new MockGemfireServer("r"); MockGemfireServer two = new MockGemfireServer("r")) {
			one.region("r").put("k", any("one"));
			two.region("r").put("k", any("two"));
			try (GemfireCluster cluster = GemfireCluster.open(servers(one.address(), two.address()))) {
				assertThat(List.of(value(cluster.get("r", "k")), value(cluster.get("r", "k")),
						value(cluster.get("r", "k")), value(cluster.get("r", "k"))))
					.containsExactly("one", "two", "one", "two");
			}
		}
	}

	@Test
	void aServerThatNeverOpensIsSkipped() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r")) {
			server.region("r").put("k", any("value"));
			String closed = "127.0.0.1:" + closedPort();
			try (GemfireCluster cluster = GemfireCluster.open(servers(closed, server.address()))) {
				assertThat(value(cluster.get("r", "k"))).isEqualTo("value");
			}
		}
	}

	@Test
	void aMissingRegionFailsWithoutTryingAnotherServer() throws Exception {
		try (MockGemfireServer one = new MockGemfireServer("r"); MockGemfireServer two = new MockGemfireServer("r")) {
			try (GemfireCluster cluster = GemfireCluster.open(servers(one.address(), two.address()))) {
				assertThatThrownBy(() -> cluster.get("missing", "k")).isInstanceOf(GemfireException.class)
					.hasMessageContaining("FAILED_PRECONDITION")
					.hasMessageContaining("Region not found: missing");
			}
		}
	}

	@Test
	void aSwapComparesTheValueAndIsFalseWhenItMoved() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r")) {
			try (GemfireCluster cluster = GemfireCluster.open(servers(server.address()))) {
				Any first = any("1");
				assertThat(cluster.putIfAbsent("r", "k", first)).isTrue();
				assertThat(cluster.putIfAbsent("r", "k", any("other"))).isFalse();
				assertThat(cluster.replaceIf("r", "k", first, any("2"))).isTrue();
				assertThat(cluster.replaceIf("r", "k", first, any("3"))).isFalse();
				assertThat(value(cluster.get("r", "k"))).isEqualTo("2");
			}
		}
	}

	@Test
	void theStreamsWriteReadAndRemove() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r")) {
			try (GemfireCluster cluster = GemfireCluster.open(servers(server.address()))) {
				cluster.putAll("r", List.of(new GemfireCluster.AnyEntry("a", any("1")),
						new GemfireCluster.AnyEntry("b", any("2"))));
				assertThat(server.keys("r")).containsExactly("a", "b");
				List<am.ik.sluice.gemfire.v1.proto.Entry> found = cluster.getAll("r", List.of("a", "b", "c"));
				assertThat(found).hasSize(2);
				assertThat(server.region("r")).hasSize(2);
				assertThat(cluster.keys("r")).containsExactlyInAnyOrder("a", "b");
				assertThat(cluster.entryCount("r")).isEqualTo(2);
			}
		}
	}

	@Test
	void aQueryCarriesItsFieldNamesAndRows() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r")) {
			server.queryAnswer(List.of("day", "requests"),
					List.of(am.ik.sluice.gemfire.v1.proto.QueryRow.newBuilder()
						.addFields(QueryValue.newBuilder().setString("2026-12-02"))
						.addFields(QueryValue.newBuilder().setInt64(3))
						.build()));
			try (GemfireCluster cluster = GemfireCluster.open(servers(server.address()))) {
				GemfireCluster.QueryRows rows = cluster.query("SELECT d.day AS day FROM /r d", List.of());
				assertThat(rows.fieldNames()).containsExactly("day", "requests");
				assertThat(rows.rows()).hasSize(1);
				assertThat(rows.rows().get(0).get(0).getString()).isEqualTo("2026-12-02");
				assertThat(rows.rows().get(0).get(1).getInt64()).isEqualTo(3);
			}
		}
	}

	@Test
	void mtlsVerifiesTheServerByNameAndPresentsTheClient() throws Exception {
		org.junit.jupiter.api.Assumptions.assumeTrue(TestCertificates.opensslAvailable(), "openssl is not available");
		TestCertificates certificates = TestCertificates.create();
		io.netty.handler.ssl.SslContext ssl = io.grpc.netty.GrpcSslContexts
			.forServer(certificates.serverCert.toFile(), certificates.serverKey.toFile())
			.trustManager(certificates.ca.toFile())
			.clientAuth(io.netty.handler.ssl.ClientAuth.REQUIRE)
			.build();
		try (MockGemfireServer server = new MockGemfireServer(
				io.grpc.netty.NettyServerBuilder.forPort(0).sslContext(ssl), "r")) {
			server.region("r").put("k", any("tls"));
			GemfireSettings settings = GemfireSettings.builder()
				.label("test")
				.servers(List.of(server.address()))
				.tls(new GemfireSettings.Tls(certificates.ca, certificates.clientCert, certificates.clientKey,
						"localhost"))
				.timeout(Duration.ofSeconds(5))
				.build();
			try (GemfireCluster cluster = GemfireCluster.open(settings)) {
				assertThat(value(cluster.get("r", "k"))).isEqualTo("tls");
			}
		}
	}

	@Test
	void aPkcs1RsaKeyIsReadAsWellAsPkcs8() throws Exception {
		org.junit.jupiter.api.Assumptions.assumeTrue(TestCertificates.opensslAvailable(), "openssl is not available");
		java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("sluice-keys");
		java.nio.file.Path pkcs1 = dir.resolve("pkcs1.pem");
		java.nio.file.Path pkcs8 = dir.resolve("pkcs8.pem");
		openssl(dir, "genrsa", "-traditional", "-out", pkcs1.toString(), "2048");
		openssl(dir, "genpkey", "-algorithm", "RSA", "-out", pkcs8.toString());

		assertThat(GemfireTransport.privateKey(pkcs1)).isInstanceOf(java.security.interfaces.RSAPrivateKey.class);
		assertThat(GemfireTransport.privateKey(pkcs8)).isInstanceOf(java.security.interfaces.RSAPrivateKey.class);
	}

	private static void openssl(java.nio.file.Path dir, String... arguments) throws Exception {
		List<String> command = new java.util.ArrayList<>(List.of("openssl"));
		command.addAll(List.of(arguments));
		Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
		String output = new String(process.getInputStream().readAllBytes());
		if (!process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS) || process.exitValue() != 0) {
			throw new IllegalStateException("openssl failed: " + output);
		}
	}

	@Test
	void theLocatorNamesTheServersAndTheAnswersAreAcknowledged() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r");
				MockLocator locator = new MockLocator(List.of(server.address()))) {
			server.region("r").put("k", any("named"));
			try (GemfireCluster cluster = GemfireCluster.open(locators(locator.address()))) {
				assertThat(value(cluster.get("r", "k"))).isEqualTo("named");
				eventually(() -> locator.acks() >= 1);
				assertThat(locator.requests().get(0).getResourceNamesList()).containsExactly(LocatorFollower.RESOURCE);
				assertThat(locator.requests().get(0).getTypeUrl()).isEqualTo(LocatorFollower.EDS);
			}
		}
	}

	@Test
	void anAnswerNamingNoneKeepsTheServersKnown() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r");
				MockLocator locator = new MockLocator(List.of(server.address()))) {
			server.region("r").put("k", any("kept"));
			try (GemfireCluster cluster = GemfireCluster.open(locators(locator.address()))) {
				assertThat(value(cluster.get("r", "k"))).isEqualTo("kept");
				locator.publishEmpty();
				eventually(() -> locator.requests().size() >= 2);
				assertThat(value(cluster.get("r", "k"))).isEqualTo("kept");
			}
		}
	}

	@Test
	void anUnusableAnswerIsRefusedAndTheServersKept() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r");
				MockLocator locator = new MockLocator(List.of(server.address()))) {
			server.region("r").put("k", any("kept"));
			try (GemfireCluster cluster = GemfireCluster.open(locators(locator.address()))) {
				assertThat(value(cluster.get("r", "k"))).isEqualTo("kept");
				locator.publishInvalid();
				eventually(() -> locator.nacks() >= 1);
				assertThat(locator.lastNack().getErrorDetail().getCode()).isEqualTo(3);
				assertThat(value(cluster.get("r", "k"))).isEqualTo("kept");
			}
		}
	}

	@Test
	void theLocatorsAreTriedInOrder() throws Exception {
		try (MockGemfireServer server = new MockGemfireServer("r");
				MockLocator locator = new MockLocator(List.of(server.address()))) {
			server.region("r").put("k", any("second"));
			String closed = "127.0.0.1:" + closedPort();
			try (GemfireCluster cluster = GemfireCluster.open(locators(closed, locator.address()))) {
				assertThat(value(cluster.get("r", "k"))).isEqualTo("second");
			}
		}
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
