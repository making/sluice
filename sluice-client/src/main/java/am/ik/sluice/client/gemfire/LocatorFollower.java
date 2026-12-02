package am.ik.sluice.client.gemfire;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import am.ik.sluice.envoy.config.core.v3.proto.Address;
import am.ik.sluice.envoy.config.core.v3.proto.HealthStatus;
import am.ik.sluice.envoy.config.core.v3.proto.Node;
import am.ik.sluice.envoy.config.core.v3.proto.SocketAddress;
import am.ik.sluice.envoy.config.endpoint.v3.proto.ClusterLoadAssignment;
import am.ik.sluice.envoy.config.endpoint.v3.proto.LbEndpoint;
import am.ik.sluice.envoy.config.endpoint.v3.proto.LocalityLbEndpoints;
import am.ik.sluice.envoy.service.discovery.v3.proto.AggregatedDiscoveryServiceGrpc;
import am.ik.sluice.envoy.service.discovery.v3.proto.DiscoveryRequest;
import am.ik.sluice.envoy.service.discovery.v3.proto.DiscoveryResponse;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.Status;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

/**
 * The servers the locators name: an xDS subscription (the aggregated discovery service,
 * state of the world) to the endpoints of {@code gemfire_grpc}, each answer acknowledged
 * (an unusable one refused, the servers kept), followed while it lasts. The locators are
 * tried in order, a round of them again after a pause while none answers; the servers
 * known stay meanwhile, and an answer naming none keeps them too (a locator that just
 * started may know none yet).
 */
final class LocatorFollower implements Runnable {

	/** The type of the resources asked for: the endpoint discovery's. */
	static final String EDS = "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment";

	/** The resource a GemFire locator names its servers' gRPC endpoints by. */
	static final String RESOURCE = "gemfire_grpc";

	private static final Logger log = LoggerFactory.getLogger(LocatorFollower.class);

	/**
	 * The pause after a round of the locators none answered, doubled each round in a row.
	 */
	private static final Duration PAUSE = Duration.ofSeconds(1);

	/** The longest pause between rounds. */
	private static final Duration PAUSE_MAX = Duration.ofSeconds(30);

	/** {@code google.rpc.Code.INVALID_ARGUMENT}: why an answer is refused. */
	private static final int INVALID_ARGUMENT = 3;

	private final String label;

	private final List<String> locators;

	private final GemfireTransport transport;

	private final ServerList servers;

	/** What was logged last of each locator: a failure repeating is not logged again. */
	private final Map<String, @Nullable String> logged = new HashMap<>();

	private volatile boolean running = true;

	private volatile @Nullable Thread thread;

	LocatorFollower(String label, List<String> locators, GemfireTransport transport, ServerList servers) {
		this.label = label;
		this.locators = locators;
		this.transport = transport;
		this.servers = servers;
	}

	/** Starts following on a daemon thread. */
	void start() {
		this.thread = Thread.ofPlatform().daemon().name("sluice-gemfire-locators").unstarted(this);
		this.thread.start();
	}

	void stop() {
		this.running = false;
		Thread thread = this.thread;
		if (thread != null) {
			thread.interrupt();
		}
	}

	@Override
	public void run() {
		Duration pause = PAUSE;
		while (this.running) {
			AtomicBoolean answered = new AtomicBoolean();
			List<String> failures = new ArrayList<>();
			for (String address : this.locators) {
				if (!this.running) {
					return;
				}
				String why = subscribe(address, answered);
				if (!this.running) {
					return;
				}
				log(address, why);
				failures.add(why);
			}
			if (this.servers.nodes().isEmpty()) {
				this.servers.why("no locator answers: " + String.join("; ", failures));
			}
			pause = answered.get() ? PAUSE : min(pause.multipliedBy(2), PAUSE_MAX);
			try {
				Thread.sleep(pause);
			}
			catch (InterruptedException e) {
				return;
			}
		}
	}

	/**
	 * Follows the subscription to the locator at {@code address} until it ends (setting
	 * {@code answered} once it answered): why it ended.
	 */
	private String subscribe(String address, AtomicBoolean answered) {
		ManagedChannel channel = this.transport.channel(address);
		try {
			AggregatedDiscoveryServiceGrpc.AggregatedDiscoveryServiceStub stub = AggregatedDiscoveryServiceGrpc
				.newStub(channel);
			BlockingQueue<Object> answers = new LinkedBlockingQueue<>();
			Object end = new Object();
			AtomicReference<@Nullable StatusRuntimeException> failure = new AtomicReference<>();
			StreamObserver<DiscoveryRequest> requests = stub.streamAggregatedResources(new StreamObserver<>() {

				@Override
				public void onNext(DiscoveryResponse response) {
					answers.add(response);
				}

				@Override
				public void onError(Throwable t) {
					failure.set(t instanceof StatusRuntimeException status ? status
							: io.grpc.Status.fromThrowable(t).withCause(t).asRuntimeException());
					answers.add(end);
				}

				@Override
				public void onCompleted() {
					answers.add(end);
				}

			});
			try {
				requests.onNext(discovery("", "", null));
				String accepted = "";
				boolean first = true;
				while (this.running) {
					Object next;
					try {
						next = first ? answers.poll(this.transport.timeout.toMillis(), TimeUnit.MILLISECONDS)
								: answers.poll(PAUSE_MAX.toMillis(), TimeUnit.MILLISECONDS);
					}
					catch (InterruptedException e) {
						Thread.currentThread().interrupt();
						return address + ": interrupted";
					}
					if (next == null) {
						if (first) {
							return address + ": no answer within " + this.transport.timeout;
						}
						continue;
					}
					if (next == end) {
						StatusRuntimeException status = failure.get();
						return status == null ? address + ": the locator ended the subscription"
								: describe(address, status);
					}
					answered.set(true);
					first = false;
					DiscoveryResponse answer = (DiscoveryResponse) next;
					try {
						take(address, answer);
						accepted = answer.getVersionInfo();
						requests.onNext(discovery(accepted, answer.getNonce(), null));
					}
					catch (RuntimeException e) {
						log.warn("{}: gemfire locator {}: refused an answer: {}", this.label, address, e.getMessage());
						try {
							requests.onNext(discovery(accepted, answer.getNonce(),
									Status.newBuilder()
										.setCode(INVALID_ARGUMENT)
										.setMessage(String.valueOf(e.getMessage()))
										.build()));
						}
						catch (RuntimeException refused) {
							return address + ": the locator refused the refusal: " + refused.getMessage();
						}
					}
				}
				return address + ": stopped";
			}
			finally {
				try {
					requests.onCompleted();
				}
				catch (RuntimeException e) {
					// the stream is gone
				}
			}
		}
		catch (RuntimeException e) {
			return describe(address, e);
		}
		finally {
			channel.shutdownNow();
		}
	}

	/** Publishes the servers {@code answer} names, unless it names none. */
	private void take(String address, DiscoveryResponse answer) {
		List<String> addresses = servers(answer);
		List<GemfireNode> current = this.servers.nodes();
		if (addresses.isEmpty()) {
			if (current.isEmpty()) {
				this.servers.why("the locator " + address + " names none");
			}
			else {
				log(address, address + ": names no servers: the " + current.size() + " known kept");
			}
			return;
		}
		log(address, null);
		List<GemfireNode> nodes = new ArrayList<>(addresses.size());
		boolean unchanged = current.size() == addresses.size();
		for (int i = 0; i < addresses.size(); i++) {
			String named = addresses.get(i);
			boolean same = unchanged && current.get(i).address.equals(named);
			unchanged &= same;
			if (same) {
				nodes.add(current.get(i));
			}
			else {
				GemfireNode known = current.stream()
					.filter(node -> node.address.equals(named))
					.findFirst()
					.orElse(null);
				nodes.add(known != null ? known : new GemfireNode(named, this.transport));
			}
		}
		if (unchanged) {
			return;
		}
		log.info("{}: gemfire servers {} (locator {})", this.label, String.join(", ", addresses), address);
		this.servers.publish(nodes, "");
	}

	/**
	 * Logs {@code failure} of the locator unless it was the last logged of it; null: it
	 * answers.
	 */
	private void log(String address, @Nullable String failure) {
		String last = this.logged.get(address);
		if (java.util.Objects.equals(last, failure)) {
			return;
		}
		if (failure != null) {
			log.warn("{}: gemfire locator {}", this.label, failure);
		}
		else if (last != null) {
			log.info("{}: gemfire locator {} answers", this.label, address);
		}
		this.logged.put(address, failure);
	}

	/** A subscription, the acknowledgement of an answer or its refusal. */
	private static DiscoveryRequest discovery(String version, String nonce, @Nullable Status nack) {
		DiscoveryRequest.Builder request = DiscoveryRequest.newBuilder()
			.setVersionInfo(version)
			.setNode(Node.newBuilder()
				.setId("sluice-client-" + ProcessHandle.current().pid())
				.setCluster("sluice")
				.setUserAgentName("sluice-client"))
			.addResourceNames(RESOURCE)
			.setTypeUrl(EDS)
			.setResponseNonce(nonce);
		if (nack != null) {
			request.setErrorDetail(nack);
		}
		return request.build();
	}

	/** The servers {@code answer} names ({@code host:port}, sorted). */
	static List<String> servers(DiscoveryResponse answer) {
		if (!answer.getTypeUrl().equals(EDS)) {
			throw new IllegalArgumentException("resources of type " + answer.getTypeUrl());
		}
		TreeSet<String> servers = new TreeSet<>();
		for (Any resource : answer.getResourcesList()) {
			if (!resource.getTypeUrl().equals(EDS)) {
				throw new IllegalArgumentException("a resource of type " + resource.getTypeUrl());
			}
			ClusterLoadAssignment assignment;
			try {
				assignment = ClusterLoadAssignment.parseFrom(resource.getValue());
			}
			catch (InvalidProtocolBufferException e) {
				throw new IllegalArgumentException("a ClusterLoadAssignment: " + e.getMessage(), e);
			}
			if (!assignment.getClusterName().equals(RESOURCE)) {
				continue;
			}
			for (LocalityLbEndpoints locality : assignment.getEndpointsList()) {
				for (LbEndpoint endpoint : locality.getLbEndpointsList()) {
					HealthStatus health = endpoint.getHealthStatus();
					boolean serving = health == HealthStatus.UNKNOWN || health == HealthStatus.HEALTHY
							|| health == HealthStatus.DEGRADED;
					if (!serving || !endpoint.hasEndpoint()) {
						continue;
					}
					Address address = endpoint.getEndpoint().getAddress();
					if (address == null || !address.hasSocketAddress()) {
						continue;
					}
					SocketAddress socket = address.getSocketAddress();
					if (!socket.hasPortValue() || socket.getAddress().isEmpty()) {
						continue;
					}
					String host = socket.getAddress().contains(":") && !socket.getAddress().startsWith("[")
							? "[" + socket.getAddress() + "]" : socket.getAddress();
					servers.add(host + ":" + socket.getPortValue());
				}
			}
		}
		return List.copyOf(servers);
	}

	private static Duration min(Duration one, Duration two) {
		return one.compareTo(two) <= 0 ? one : two;
	}

	private static String describe(String address, Throwable e) {
		StringBuilder why = new StringBuilder(address).append(": ").append(e.getMessage());
		Throwable cause = e.getCause();
		while (cause != null) {
			String next = String.valueOf(cause.getMessage());
			if (!why.toString().contains(next)) {
				why.append(": ").append(next);
			}
			cause = cause.getCause();
		}
		return why.toString();
	}

}
