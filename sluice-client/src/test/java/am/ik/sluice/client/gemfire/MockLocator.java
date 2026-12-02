package am.ik.sluice.client.gemfire;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import am.ik.sluice.envoy.config.core.v3.proto.Address;
import am.ik.sluice.envoy.config.core.v3.proto.SocketAddress;
import am.ik.sluice.envoy.config.endpoint.v3.proto.ClusterLoadAssignment;
import am.ik.sluice.envoy.config.endpoint.v3.proto.Endpoint;
import am.ik.sluice.envoy.config.endpoint.v3.proto.LbEndpoint;
import am.ik.sluice.envoy.config.endpoint.v3.proto.LocalityLbEndpoints;
import am.ik.sluice.envoy.service.discovery.v3.proto.AggregatedDiscoveryServiceGrpc;
import am.ik.sluice.envoy.service.discovery.v3.proto.DiscoveryRequest;
import am.ik.sluice.envoy.service.discovery.v3.proto.DiscoveryResponse;
import com.google.protobuf.Any;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

/**
 * A GemFire locator's xDS for the tests: ADS answers a {@code gemfire_grpc} EDS with the
 * servers given (or none, or an unusable answer), and records the acknowledgements and
 * refusals it gets.
 */
public final class MockLocator implements AutoCloseable {

	private final Server server;

	private final List<DiscoveryRequest> requests = new CopyOnWriteArrayList<>();

	private final AtomicInteger acks = new AtomicInteger();

	private final AtomicInteger nacks = new AtomicInteger();

	private final AtomicReference<DiscoveryRequest> lastNack = new AtomicReference<>();

	private final CountDownLatch subscribed = new CountDownLatch(1);

	private volatile List<String> servers;

	private volatile boolean empty;

	private volatile boolean invalid;

	private volatile @org.jspecify.annotations.Nullable StreamObserver<DiscoveryResponse> output;

	private volatile String nonce = "1";

	public MockLocator(List<String> servers) throws java.io.IOException {
		this.servers = List.copyOf(servers);
		ServerBuilder<?> builder = ServerBuilder.forPort(0);
		builder.addService(new AggregatedDiscoveryServiceGrpc.AggregatedDiscoveryServiceImplBase() {
			@Override
			public StreamObserver<DiscoveryRequest> streamAggregatedResources(
					StreamObserver<DiscoveryResponse> response) {
				output = response;
				subscribed.countDown();
				return new StreamObserver<>() {
					@Override
					public void onNext(DiscoveryRequest request) {
						requests.add(request);
						if (request.getResponseNonce().isEmpty()) {
							send();
						}
						else if (request.hasErrorDetail()) {
							nacks.incrementAndGet();
							lastNack.set(request);
						}
						else {
							acks.incrementAndGet();
						}
					}

					@Override
					public void onError(Throwable t) {
					}

					@Override
					public void onCompleted() {
						response.onCompleted();
					}
				};
			}
		});
		this.server = builder.build().start();
	}

	public String address() {
		return "127.0.0.1:" + this.server.getPort();
	}

	public List<DiscoveryRequest> requests() {
		return this.requests;
	}

	public int acks() {
		return this.acks.get();
	}

	public int nacks() {
		return this.nacks.get();
	}

	public DiscoveryRequest lastNack() {
		return this.lastNack.get();
	}

	public boolean awaitSubscribed(long millis) throws InterruptedException {
		return this.subscribed.await(millis, TimeUnit.MILLISECONDS);
	}

	/** The next answer names none: the client must keep the servers it knows. */
	public void publishEmpty() {
		this.empty = true;
		this.invalid = false;
		this.nonce = String.valueOf(Long.parseLong(this.nonce) + 1);
		send();
	}

	/** The next answer is unusable: the client must refuse it. */
	public void publishInvalid() {
		this.invalid = true;
		this.nonce = String.valueOf(Long.parseLong(this.nonce) + 1);
		send();
	}

	private void send() {
		StreamObserver<DiscoveryResponse> output = this.output;
		if (output == null) {
			return;
		}
		DiscoveryResponse.Builder answer = DiscoveryResponse.newBuilder()
			.setNonce(this.nonce)
			.setVersionInfo(this.nonce);
		if (this.invalid) {
			answer.setTypeUrl("type.googleapis.com/not.the.endpoints");
		}
		else {
			answer.setTypeUrl(LocatorFollower.EDS);
			if (!this.empty) {
				for (String server : this.servers) {
					answer.addResources(Any.pack(assignment(server)));
				}
			}
		}
		try {
			output.onNext(answer.build());
		}
		catch (RuntimeException e) {
			// the client went away
		}
	}

	/** A {@code ClusterLoadAssignment} naming one {@code host:port}. */
	public static ClusterLoadAssignment assignment(String address) {
		int colon = address.lastIndexOf(':');
		return ClusterLoadAssignment.newBuilder()
			.setClusterName(LocatorFollower.RESOURCE)
			.addEndpoints(LocalityLbEndpoints.newBuilder()
				.addLbEndpoints(LbEndpoint.newBuilder()
					.setEndpoint(Endpoint.newBuilder()
						.setAddress(Address.newBuilder()
							.setSocketAddress(SocketAddress.newBuilder()
								.setAddress(address.substring(0, colon))
								.setPortValue(Integer.parseInt(address.substring(colon + 1))))))))
			.build();
	}

	@Override
	public void close() {
		this.server.shutdownNow();
	}

}
