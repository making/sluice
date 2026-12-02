package am.ik.sluice.client.gemfire;

import java.time.Duration;
import java.time.Instant;

import org.jspecify.annotations.Nullable;

import io.grpc.ManagedChannel;

/**
 * One server: its connection, built on the first call and dropped when a call timed out
 * on it, and the failures in a row that set it aside a while from where calls start.
 */
final class GemfireNode {

	/** How long a server failing is set aside: the first time, doubled each failure. */
	private static final Duration ASIDE = Duration.ofSeconds(1);

	/** The longest a server failing is set aside. */
	private static final Duration ASIDE_MAX = Duration.ofSeconds(30);

	final String address;

	private final GemfireTransport transport;

	private @Nullable ManagedChannel channel;

	private long generation;

	private int failures;

	private @Nullable Instant aside;

	GemfireNode(String address, GemfireTransport transport) {
		this.address = address;
		this.transport = transport;
	}

	/** The connection, and its generation. */
	synchronized Connection channel() {
		if (this.channel == null) {
			this.channel = this.transport.channel(this.address);
		}
		return new Connection(this.channel, this.generation);
	}

	/**
	 * Drops the connection of {@code generation}: the next call opens a new one. A call
	 * that renewed it since is left alone.
	 */
	synchronized void renew(long generation) {
		if (this.generation == generation && this.channel != null) {
			this.channel.shutdownNow();
			this.channel = null;
			this.generation++;
		}
	}

	synchronized void failed() {
		this.failures = Math.min(this.failures + 1, 6);
		long aside = ASIDE.toMillis() << Math.min(this.failures - 1, 5);
		this.aside = Instant.now().plusMillis(Math.min(aside, ASIDE_MAX.toMillis()));
	}

	synchronized void answered() {
		this.failures = 0;
		this.aside = null;
	}

	synchronized boolean aside(Instant now) {
		return this.aside != null && this.aside.isAfter(now);
	}

	synchronized void close() {
		if (this.channel != null) {
			this.channel.shutdownNow();
			this.channel = null;
		}
	}

	@Override
	public String toString() {
		return this.address;
	}

	record Connection(ManagedChannel channel, long generation) {
	}

}
