package am.ik.sluice.client.usage;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The queue: what it holds, what it drops, the batch it retries, and the stop that does
 * not wait on a store that is down.
 */
class LlmUsageRecorderTest {

	private static final LlmUsageRecord RECORD = new LlmUsageRecord("client", "request", 0, 1, 1, "route", "openai",
			"m", false, "complete", 200, "/v1/chat/completions", 1, 2, 0, 0, "");

	private static LlmUsageRecorder recorder(LlmUsageRecorder.BatchWriter writer, int queueSize,
			SimpleMeterRegistry meters) {
		return new LlmUsageRecorder(writer, queueSize, Duration.ofSeconds(30), 5, meters);
	}

	private static long counter(SimpleMeterRegistry meters, String name) {
		return (long) meters.find(name).counters().stream().mapToDouble(Counter::count).sum();
	}

	private static void eventually(java.util.function.BooleanSupplier condition) throws InterruptedException {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (!condition.getAsBoolean()) {
			if (System.nanoTime() > deadline) {
				throw new AssertionError("the condition did not hold");
			}
			Thread.sleep(10);
		}
	}

	@Test
	void aFullQueueDropsAndCounts() throws Exception {
		SimpleMeterRegistry meters = new SimpleMeterRegistry();
		CountDownLatch held = new CountDownLatch(1);
		CountDownLatch release = new CountDownLatch(1);
		LlmUsageRecorder recorder = recorder((bootId, entries) -> {
			held.countDown();
			release.await(10, TimeUnit.SECONDS);
		}, 2, meters);

		recorder.start();
		try {
			// the first batch is in flight, the queue holds two, the rest drops
			recorder.record(RECORD);
			assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();
			for (int i = 0; i < 10; i++) {
				recorder.record(RECORD);
			}
			assertThat(counter(meters, "sluice.client.llm.usage.dropped")).isGreaterThanOrEqualTo(8);
		}
		finally {
			release.countDown();
			recorder.stop(Duration.ofSeconds(5));
		}
	}

	@Test
	void aFailedBatchIsRetriedAndWrittenOnce() throws Exception {
		SimpleMeterRegistry meters = new SimpleMeterRegistry();
		AtomicInteger attempts = new AtomicInteger();
		List<Long> written = new CopyOnWriteArrayList<>();
		LlmUsageRecorder recorder = recorder((bootId, entries) -> {
			if (attempts.incrementAndGet() <= 2) {
				throw new IllegalStateException("the store is down");
			}
			entries.forEach(entry -> written.add(entry.seq()));
		}, 16, meters);

		recorder.start();
		try {
			recorder.record(RECORD);
			eventually(() -> written.size() == 1);
			assertThat(counter(meters, "sluice.client.llm.usage.written")).isEqualTo(1);
			assertThat(attempts.get()).isGreaterThanOrEqualTo(3);
		}
		finally {
			recorder.stop(Duration.ofSeconds(5));
		}
	}

	@Test
	void aBatchGivenUpIsCountedAndTheNextGoesOn() throws Exception {
		SimpleMeterRegistry meters = new SimpleMeterRegistry();
		AtomicInteger attempts = new AtomicInteger();
		List<Long> written = new CopyOnWriteArrayList<>();
		LlmUsageRecorder recorder = new LlmUsageRecorder((bootId, entries) -> {
			// the first batch fails every time; the second succeeds
			if (attempts.incrementAndGet() <= 3) {
				throw new IllegalStateException("the store is down");
			}
			entries.forEach(entry -> written.add(entry.seq()));
		}, 16, Duration.ofSeconds(30), 3, meters);

		recorder.start();
		try {
			recorder.record(RECORD);
			eventually(() -> counter(meters, "sluice.client.llm.usage.failed") == 1);
			recorder.record(RECORD);
			eventually(() -> written.size() == 1);
			assertThat(written).containsExactly(2L);
		}
		finally {
			recorder.stop(Duration.ofSeconds(5));
		}
	}

	@Test
	void stopReturnsWithinTheGraceWhenTheStoreIsDown() {
		SimpleMeterRegistry meters = new SimpleMeterRegistry();
		LlmUsageRecorder recorder = recorder((bootId, entries) -> {
			throw new IllegalStateException("the store is down");
		}, 16, meters);
		recorder.start();
		recorder.record(RECORD);

		long started = System.nanoTime();
		recorder.stop(Duration.ofMillis(500));
		long elapsed = Duration.ofNanos(System.nanoTime() - started).toMillis();

		assertThat(elapsed).isLessThan(2000);
	}

	@Test
	void nothingIsWrittenBeforeTheRecorderStarts() {
		SimpleMeterRegistry meters = new SimpleMeterRegistry();
		List<LlmUsageRecorder.Entry> written = new ArrayList<>();
		LlmUsageRecorder recorder = recorder((bootId, entries) -> written.addAll(entries), 16, meters);
		for (int i = 0; i < 5; i++) {
			recorder.record(RECORD);
		}
		assertThat(written).isEmpty();
	}

}
