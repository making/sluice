package am.ik.sluice.client.usage;

import java.time.Duration;

/**
 * Where the {@code llm-usage} filter records what it read. {@link #record} runs on the
 * virtual thread relaying a connection: it must not block, must not throw, and must not
 * do I/O. Everything else belongs to the implementation's own thread(s); a store being
 * down never reaches the tunnel.
 */
public interface LlmUsageSink {

	/** Records one request; never blocks and never throws. */
	void record(LlmUsageRecord record);

	/** Starts what the sink does in the background; by default nothing. */
	default void start() {
	}

	/** Stops within {@code grace}, flushing what it can; by default nothing. */
	default void stop(Duration grace) {
	}

	/** The sink that stores nothing. */
	static LlmUsageSink none() {
		return None.INSTANCE;
	}

	enum None implements LlmUsageSink {

		INSTANCE;

		@Override
		public void record(LlmUsageRecord record) {
		}

	}

}
