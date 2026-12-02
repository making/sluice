package am.ik.sluice.client.gemfire;

import java.time.Duration;
import java.util.List;

/**
 * The servers known now, and why there are none when so. The locators publish; the calls
 * read, and wait a while for the first servers.
 */
final class ServerList {

	private List<GemfireNode> nodes = List.of();

	private String why = "no locator answered yet";

	synchronized void publish(List<GemfireNode> nodes, String why) {
		this.nodes = List.copyOf(nodes);
		this.why = why;
		notifyAll();
	}

	/** Says why there are none, keeping the ones there are. */
	synchronized void why(String why) {
		if (this.nodes.isEmpty()) {
			this.why = why;
		}
		notifyAll();
	}

	synchronized List<GemfireNode> await(Duration timeout) throws GemfireException {
		long deadline = System.nanoTime() + timeout.toNanos();
		while (this.nodes.isEmpty()) {
			long left = deadline - System.nanoTime();
			if (left <= 0) {
				throw new GemfireException("no servers: " + this.why);
			}
			try {
				wait(Math.max(1, (left + 999_999) / 1_000_000));
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new GemfireException("no servers: " + this.why, e);
			}
		}
		return this.nodes;
	}

	synchronized List<GemfireNode> nodes() {
		return this.nodes;
	}

	synchronized String why() {
		return this.why;
	}

}
