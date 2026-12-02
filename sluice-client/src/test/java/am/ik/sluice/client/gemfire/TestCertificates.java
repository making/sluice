package am.ik.sluice.client.gemfire;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * A CA, a server certificate naming {@code localhost}, and a client certificate, for the
 * tests' mTLS: made by openssl, deleted when the JVM exits.
 */
final class TestCertificates {

	final Path ca;

	final Path serverCert;

	final Path serverKey;

	final Path clientCert;

	final Path clientKey;

	private TestCertificates(Path dir) {
		this.ca = dir.resolve("ca.pem");
		this.serverCert = dir.resolve("server.pem");
		this.serverKey = dir.resolve("server.key");
		this.clientCert = dir.resolve("client.pem");
		this.clientKey = dir.resolve("client.key");
	}

	static boolean opensslAvailable() {
		try {
			return new ProcessBuilder("openssl", "version").start().waitFor(30, TimeUnit.SECONDS);
		}
		catch (Exception e) {
			return false;
		}
	}

	static TestCertificates create() throws Exception {
		Path dir = Files.createTempDirectory("sluice-gemfire-tls");
		dir.toFile().deleteOnExit();
		TestCertificates certificates = new TestCertificates(dir);
		run(dir, "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.pem",
				"-days", "1", "-subj", "/CN=sluice-test-ca");
		certificate(dir, certificates, "server", "/CN=localhost", "DNS:localhost,IP:127.0.0.1");
		certificate(dir, certificates, "client", "/CN=sluice-client", "DNS:sluice-client");
		return certificates;
	}

	private static void certificate(Path dir, TestCertificates certificates, String name, String subject,
			String altNames) throws Exception {
		run(dir, "openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", name + ".key", "-out", name + ".csr",
				"-subj", subject);
		Path extensions = dir.resolve(name + ".ext");
		Files.writeString(extensions, "subjectAltName=" + altNames + "\n");
		run(dir, "openssl", "x509", "-req", "-in", name + ".csr", "-CA", "ca.pem", "-CAkey", "ca.key",
				"-CAcreateserial", "-out", name + ".pem", "-days", "1", "-extfile",
				extensions.getFileName().toString());
	}

	private static void run(Path dir, String... command) throws Exception {
		Process process = new ProcessBuilder(List.of(command)).directory(dir.toFile())
			.redirectErrorStream(true)
			.start();
		String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
		if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
			throw new IllegalStateException(String.join(" ", command) + " failed: " + output);
		}
	}

}
