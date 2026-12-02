package am.ik.sluice.client.usage;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * The sink's queue: {@link #record} only offers to a bounded queue (counting a drop when
 * it is full), and one daemon thread writes the batches, one in flight, retrying a failed
 * one with a backoff (1s, doubled, 30s at most) until it succeeds, is too old, or its
 * attempts run out. A batch never blocks delivery forever, and nothing is replayed
 * unboundedly.
 * <p>
 * Batches stay in order, which is what makes the daily aggregate's monotonic sequence
 * correct: a batch dropped leaves a gap, and a later batch's numbers still apply.
 */
public final class LlmUsageRecorder implements LlmUsageSink {

	private static final Logger log = LoggerFactory.getLogger(LlmUsageRecorder.class);

	/** How long a record waits for a batch at most. */
	private static final Duration BACKOFF_MAX = Duration.ofSeconds(30);

	/** The most records one batch carries. */
	private static final int MAX_BATCH = 256;

	private final BlockingQueue<Entry> queue;

	private final BatchWriter writer;

	private final int maxAttempts;

	private final Duration maxAge;

	private final Counter dropped;

	private final Counter written;

	private final Counter failed;

	private final AtomicLong sequence = new AtomicLong();

	private final AtomicLong lastFailure = new AtomicLong();

	private final String bootId = UUID.randomUUID().toString();

	private volatile boolean running;

	private volatile boolean stopping;

	private volatile @org.jspecify.annotations.Nullable Thread thread;

	/**
	 * @param writer where a batch goes
	 * @param queueSize the most records held waiting
	 * @param maxAge the oldest a batch may be retried
	 * @param maxAttempts the most times a batch is retried
	 * @param meters where the queue and the counts are
	 */
	public LlmUsageRecorder(BatchWriter writer, int queueSize, Duration maxAge, int maxAttempts, MeterRegistry meters) {
		this.writer = writer;
		this.queue = new ArrayBlockingQueue<>(Math.max(1, queueSize));
		this.maxAge = maxAge == null || maxAge.isNegative() ? Duration.ofSeconds(60) : maxAge;
		this.maxAttempts = Math.max(1, maxAttempts);
		this.dropped = Counter.builder("sluice.client.llm.usage.dropped")
			.description("LLM usage records dropped: the sink's queue was full, or a batch was given up")
			.tag("reason", "queue_full")
			.register(meters);
		this.written = Counter.builder("sluice.client.llm.usage.written")
			.description("LLM usage records the sink wrote")
			.register(meters);
		this.failed = Counter.builder("sluice.client.llm.usage.failed")
			.description("LLM usage records a batch gave up on")
			.register(meters);
		Gauge.builder("sluice.client.llm.usage.queued", this.queue, BlockingQueue::size)
			.description("LLM usage records waiting for the sink")
			.register(meters);
	}

	@Override
	public void record(LlmUsageRecord record) {
		if (!this.queue.offer(new Entry(record, this.sequence.incrementAndGet()))) {
			this.dropped.increment();
		}
	}

	@Override
	public void start() {
		if (this.running) {
			return;
		}
		this.running = true;
		this.thread = Thread.ofPlatform().daemon().name("sluice-llm-usage").unstarted(this::drain);
		this.thread.start();
	}

	@Override
	public void stop(Duration grace) {
		this.stopping = true;
		Thread thread = this.thread;
		this.running = false;
		if (thread == null) {
			return;
		}
		try {
			thread.join(Math.max(1, grace.toMillis()));
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		if (thread.isAlive()) {
			thread.interrupt();
		}
	}

	private void drain() {
		long backoff = 1000;
		while (this.running || !this.queue.isEmpty()) {
			Entry first;
			try {
				first = this.queue.poll(200, TimeUnit.MILLISECONDS);
			}
			catch (InterruptedException e) {
				if (this.stopping) {
					return;
				}
				continue;
			}
			if (first == null) {
				continue;
			}
			List<Entry> batch = new ArrayList<>();
			batch.add(first);
			this.queue.drainTo(batch, MAX_BATCH - 1);
			if (this.write(batch)) {
				this.written.increment(batch.size());
				backoff = 1000;
			}
			else {
				backoff = Math.min(backoff * 2, BACKOFF_MAX.toMillis());
			}
		}
	}

	/** Whether the batch was written; retries it as the backoff allows. */
	private boolean write(List<Entry> batch) {
		long started = System.nanoTime();
		for (int attempt = 1;; attempt++) {
			try {
				this.writer.write(this.bootId, batch);
				return true;
			}
			catch (Exception e) {
				long age = (System.nanoTime() - started) / 1_000_000;
				boolean giveUp = this.stopping || attempt >= this.maxAttempts || age >= this.maxAge.toMillis();
				this.throttled(e, attempt, batch.size(), giveUp);
				if (giveUp) {
					this.failed.increment(batch.size());
					return false;
				}
				try {
					Thread.sleep(Math.min(1000L << Math.min(attempt - 1, 5), BACKOFF_MAX.toMillis()));
				}
				catch (InterruptedException interrupted) {
					Thread.currentThread().interrupt();
					if (this.stopping) {
						this.failed.increment(batch.size());
						return false;
					}
				}
			}
		}
	}

	/** Logs a failure at most once every 30s: a store down is not a line per batch. */
	private void throttled(Exception e, int attempt, int records, boolean giveUp) {
		long now = System.nanoTime();
		long last = this.lastFailure.get();
		if (giveUp || now - last > TimeUnit.SECONDS.toNanos(30)) {
			this.lastFailure.set(now);
			if (giveUp) {
				log.warn("llm usage: dropped {} records after {} attempts: {}", records, attempt, e.getMessage());
			}
			else {
				log.warn("llm usage: write failed (attempt {}): {}", attempt, e.getMessage());
			}
		}
	}

	/** Where a batch of records goes. */
	public interface BatchWriter {

		/**
		 * Writes the batch; throwing fails it, and the recorder retries.
		 * @param bootId this process's id, part of every key
		 * @param entries the records, with their per-process sequence
		 */
		void write(String bootId, List<Entry> entries) throws Exception;

	}

	/** One record and its per-process sequence. */
	public record Entry(LlmUsageRecord record, long seq) {
	}

}
