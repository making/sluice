package am.ik.sluice.client.gemfire;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.jspecify.annotations.Nullable;

import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import io.netty.channel.ChannelOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

/**
 * How the servers and the locators are reached: the TLS, the token, the timeout. A
 * channel is built on first use and connects on its first call: opening a cluster's
 * client, even with the cluster down, waits on nothing.
 */
final class GemfireTransport {

	/** TCP keepalive of the connections: a peer gone quietly is found by the kernel. */
	private static final Duration KEEPALIVE = Duration.ofSeconds(30);

	private static final Duration KEEPALIVE_TIMEOUT = Duration.ofSeconds(10);

	private final @Nullable SslContext ssl;

	private final @Nullable String serverName;

	private final @Nullable ClientInterceptor token;

	final Duration timeout;

	GemfireTransport(GemfireSettings settings) {
		this.timeout = settings.timeout();
		GemfireSettings.@Nullable Tls tls = settings.tls();
		this.ssl = tls == null ? null : ssl(tls);
		this.serverName = tls == null ? null : tls.serverName();
		this.token = settings.token() == null ? null : token(settings.token());
	}

	private static SslContext ssl(GemfireSettings.Tls tls) {
		SslContextBuilder builder = GrpcSslContexts.forClient();
		if (tls.caPem() != null) {
			builder.trustManager(tls.caPem().toFile());
		}
		java.nio.file.Path cert = tls.certPem();
		java.nio.file.Path key = tls.keyPem();
		try {
			if (cert != null && key != null) {
				builder.keyManager(privateKey(key), certificates(cert));
			}
			return builder.build();
		}
		catch (IOException | java.security.GeneralSecurityException e) {
			throw new IllegalArgumentException("the TLS of the gemfire cluster cannot be read: " + e.getMessage(), e);
		}
	}

	/**
	 * The key in {@code file}: PKCS#8 (`BEGIN PRIVATE KEY`), or a PKCS#1 RSA key (`BEGIN
	 * RSA PRIVATE KEY`, what openssl writes by default), wrapped in PKCS#8 as the JDK
	 * reads it.
	 */
	static java.security.PrivateKey privateKey(java.nio.file.Path file)
			throws IOException, java.security.GeneralSecurityException {
		String pem = java.nio.file.Files.readString(file, java.nio.charset.StandardCharsets.US_ASCII);
		if (pem.contains("ENCRYPTED PRIVATE KEY")) {
			throw new IllegalArgumentException(file + ": an encrypted key is no use here");
		}
		byte[] der = pem(pem);
		if (pem.contains("BEGIN RSA PRIVATE KEY")) {
			der = pkcs8(der);
		}
		else if (!pem.contains("BEGIN PRIVATE KEY")) {
			throw new IllegalArgumentException(file + ": a PKCS#8 or PKCS#1 RSA private key is needed"
					+ " (convert an EC one with: openssl pkcs8 -topk8 -nocrypt)");
		}
		return java.security.KeyFactory.getInstance("RSA")
			.generatePrivate(new java.security.spec.PKCS8EncodedKeySpec(der));
	}

	private static java.security.cert.X509Certificate[] certificates(java.nio.file.Path file)
			throws IOException, java.security.GeneralSecurityException {
		java.security.cert.CertificateFactory factory = java.security.cert.CertificateFactory.getInstance("X.509");
		java.util.Collection<? extends java.security.cert.Certificate> chain = factory
			.generateCertificates(new java.io.ByteArrayInputStream(java.nio.file.Files.readAllBytes(file)));
		return chain.toArray(new java.security.cert.X509Certificate[0]);
	}

	private static byte[] pem(String pem) {
		String base64 = pem.replaceAll("-----BEGIN [^-]+-----", "")
			.replaceAll("-----END [^-]+-----", "")
			.replaceAll("\\s", "");
		return java.util.Base64.getDecoder().decode(base64);
	}

	/** A PKCS#1 RSAPrivateKey wrapped in a PKCS#8 PrivateKeyInfo. */
	private static byte[] pkcs8(byte[] pkcs1) {
		byte[] algorithm = { 0x30, 0x0d, 0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01,
				0x01, 0x01, 0x05, 0x00 };
		byte[] version = { 0x02, 0x01, 0x00 };
		byte[] octet = der(0x04, pkcs1);
		byte[] content = new byte[version.length + algorithm.length + octet.length];
		System.arraycopy(version, 0, content, 0, version.length);
		System.arraycopy(algorithm, 0, content, version.length, algorithm.length);
		System.arraycopy(octet, 0, content, version.length + algorithm.length, octet.length);
		return der(0x30, content);
	}

	private static byte[] der(int tag, byte[] content) {
		int length = content.length;
		byte[] header;
		if (length < 0x80) {
			header = new byte[] { (byte) tag, (byte) length };
		}
		else if (length < 0x100) {
			header = new byte[] { (byte) tag, (byte) 0x81, (byte) length };
		}
		else {
			header = new byte[] { (byte) tag, (byte) 0x82, (byte) (length >> 8), (byte) length };
		}
		byte[] der = new byte[header.length + content.length];
		System.arraycopy(header, 0, der, 0, header.length);
		System.arraycopy(content, 0, der, header.length, content.length);
		return der;
	}

	private static ClientInterceptor token(String token) {
		Metadata headers = new Metadata();
		headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
		return MetadataUtils.newAttachHeadersInterceptor(headers);
	}

	/** A channel to {@code host:port}; it connects on its first call. */
	ManagedChannel channel(String address) {
		int colon = address.lastIndexOf(':');
		String host = address.substring(0, colon);
		int port = Integer.parseInt(address.substring(colon + 1));
		NettyChannelBuilder builder = NettyChannelBuilder.forAddress(host, port)
			.maxInboundMessageSize(Integer.MAX_VALUE)
			.keepAliveTime(KEEPALIVE.toSeconds(), TimeUnit.SECONDS)
			.keepAliveTimeout(KEEPALIVE_TIMEOUT.toSeconds(), TimeUnit.SECONDS)
			.keepAliveWithoutCalls(true)
			.withOption(ChannelOption.SO_KEEPALIVE, true);
		if (this.ssl == null) {
			builder.usePlaintext();
		}
		else {
			builder.sslContext(this.ssl);
			if (this.serverName != null) {
				builder.overrideAuthority(this.serverName);
			}
		}
		ManagedChannel channel = builder.build();
		return this.token == null ? channel
				: (ManagedChannel) io.grpc.ClientInterceptors.intercept(channel, this.token);
	}

}
