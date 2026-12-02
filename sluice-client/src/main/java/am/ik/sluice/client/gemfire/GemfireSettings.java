package am.ik.sluice.client.gemfire;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * How a {@link GemfireCluster} reaches its cluster: the servers, or the locators naming
 * them by xDS, and the TLS and token the calls use.
 *
 * @param label its log lines begin with it
 * @param servers {@code host:port} of each server; empty when the locators are given
 * @param locators {@code host:port} of each locator, tried in order
 * @param tls null for plain TCP
 * @param token sent as {@code authorization: Bearer <token>} on every call
 * @param timeout the bound on each call, and on a discovery's first answer
 */
public record GemfireSettings(String label, List<String> servers, List<String> locators, @Nullable Tls tls,
		@Nullable String token, Duration timeout) {

	public GemfireSettings {
		Objects.requireNonNull(label, "label is required");
		servers = servers == null ? List.of() : addresses(servers, "server");
		locators = locators == null ? List.of() : addresses(locators, "locator");
		if (servers.isEmpty() == locators.isEmpty()) {
			throw new IllegalArgumentException("give the servers or the locators, not both or neither");
		}
		timeout = timeout == null || timeout.isNegative() || timeout.isZero() ? Duration.ofSeconds(5) : timeout;
	}

	/**
	 * TLS to the servers and the locators.
	 *
	 * @param caPem the CA of their certificates (PEM file); null for the system's roots
	 * @param certPem the client certificate (PEM file), with {@code keyPem}: mTLS
	 * @param keyPem the client key (PEM file)
	 * @param serverName the name verified in their certificates and sent as SNI; null for
	 * each address's host
	 */
	public record Tls(@Nullable Path caPem, @Nullable Path certPem, @Nullable Path keyPem,
			@Nullable String serverName) {

		public Tls(@Nullable Path caPem, @Nullable Path certPem, @Nullable Path keyPem, @Nullable String serverName) {
			this.caPem = caPem;
			this.certPem = certPem;
			this.keyPem = keyPem;
			this.serverName = serverName;
			if (certPem == null != (keyPem == null)) {
				throw new IllegalArgumentException("a client certificate and its key go together");
			}
		}

	}

	public static Builder builder() {
		return new Builder();
	}

	public static final class Builder {

		private String label = "gemfire";

		private List<String> servers = List.of();

		private List<String> locators = List.of();

		private @Nullable Tls tls;

		private @Nullable String token;

		private Duration timeout = Duration.ofSeconds(5);

		private Builder() {
		}

		public Builder label(String label) {
			this.label = label;
			return this;
		}

		public Builder servers(List<String> servers) {
			this.servers = servers;
			return this;
		}

		public Builder locators(List<String> locators) {
			this.locators = locators;
			return this;
		}

		public Builder tls(@Nullable Tls tls) {
			this.tls = tls;
			return this;
		}

		public Builder token(@Nullable String token) {
			this.token = token;
			return this;
		}

		public Builder timeout(Duration timeout) {
			this.timeout = timeout;
			return this;
		}

		public GemfireSettings build() {
			return new GemfireSettings(this.label, this.servers, this.locators, this.tls, this.token, this.timeout);
		}

	}

	private static List<String> addresses(List<String> addresses, String kind) {
		return addresses.stream().map(String::trim).filter(address -> !address.isEmpty()).map(address -> {
			int colon = address.lastIndexOf(':');
			if (colon <= 0 || colon == address.length() - 1) {
				throw new IllegalArgumentException("the " + kind + " " + address + " is no host:port");
			}
			try {
				Integer.parseInt(address.substring(colon + 1));
			}
			catch (NumberFormatException e) {
				throw new IllegalArgumentException("the " + kind + " " + address + " is no host:port");
			}
			return address;
		}).toList();
	}

}
