package am.ik.sluice.llm.usage.dashboard.web;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

import org.jspecify.annotations.Nullable;

import org.springframework.stereotype.Component;

/**
 * The last outcome of a query: the pages stay usable while the cluster is down, and the
 * masthead says so between navigations. The state is cached, so the status poll never
 * waits on the cluster.
 */
@Component
public class ClusterStatus {

	private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss", Locale.ROOT);

	private enum State {

		UNKNOWN, UP, DOWN

	}

	private record Snapshot(State state, String reason, Instant at) {
	}

	private volatile Snapshot snapshot = new Snapshot(State.UNKNOWN, "", Instant.now());

	public void up() {
		this.snapshot = new Snapshot(State.UP, "", Instant.now());
	}

	public void down(@Nullable String reason) {
		this.snapshot = new Snapshot(State.DOWN, reason == null || reason.isBlank() ? "no reason" : reason,
				Instant.now());
	}

	public StatusView view() {
		Snapshot current = this.snapshot;
		String state = current.state().name().toLowerCase(Locale.ROOT);
		String label = switch (current.state()) {
			case UNKNOWN -> "Checking the cluster";
			case UP -> "Cluster reachable";
			case DOWN -> "The cluster is unreachable";
		};
		String checkedAt = current.state() == State.UNKNOWN ? ""
				: CLOCK.format(current.at().atZone(ZoneId.systemDefault()));
		return new StatusView(state, label, current.reason(), checkedAt, current.state() == State.DOWN);
	}

	/**
	 * The fragment the masthead polls.
	 *
	 * @param state {@code unknown}, {@code up} or {@code down}
	 * @param label the sentence shown
	 * @param reason why the last query failed, when it did
	 * @param checkedAt the local time of the last attempt, blank before the first
	 * @param down whether to render the full-width fault band
	 */
	public record StatusView(String state, String label, String reason, String checkedAt, boolean down) {
	}

}
