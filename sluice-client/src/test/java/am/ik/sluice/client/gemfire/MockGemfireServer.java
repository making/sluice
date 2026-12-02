package am.ik.sluice.client.gemfire;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import am.ik.sluice.gemfire.v1.proto.ContainsKeyRequest;
import am.ik.sluice.gemfire.v1.proto.ContainsKeyResponse;
import am.ik.sluice.gemfire.v1.proto.Entry;
import am.ik.sluice.gemfire.v1.proto.EntryCountRequest;
import am.ik.sluice.gemfire.v1.proto.EntryCountResponse;
import am.ik.sluice.gemfire.v1.proto.GemFireGrpc;
import am.ik.sluice.gemfire.v1.proto.GetRequest;
import am.ik.sluice.gemfire.v1.proto.GetResponse;
import am.ik.sluice.gemfire.v1.proto.GetStreamRequest;
import am.ik.sluice.gemfire.v1.proto.GetStreamResponse;
import am.ik.sluice.gemfire.v1.proto.Key;
import am.ik.sluice.gemfire.v1.proto.KeySetStreamRequest;
import am.ik.sluice.gemfire.v1.proto.KeySetStreamResponse;
import am.ik.sluice.gemfire.v1.proto.PutIfAbsentRequest;
import am.ik.sluice.gemfire.v1.proto.PutIfAbsentResponse;
import am.ik.sluice.gemfire.v1.proto.PutRequest;
import am.ik.sluice.gemfire.v1.proto.PutResponse;
import am.ik.sluice.gemfire.v1.proto.PutStreamRequest;
import am.ik.sluice.gemfire.v1.proto.PutStreamResponse;
import am.ik.sluice.gemfire.v1.proto.QueryRequest;
import am.ik.sluice.gemfire.v1.proto.QueryResponse;
import am.ik.sluice.gemfire.v1.proto.QueryRow;
import am.ik.sluice.gemfire.v1.proto.RemoveRequest;
import am.ik.sluice.gemfire.v1.proto.RemoveResponse;
import am.ik.sluice.gemfire.v1.proto.RemoveStreamRequest;
import am.ik.sluice.gemfire.v1.proto.RemoveStreamResponse;
import am.ik.sluice.gemfire.v1.proto.ReplaceIfRequest;
import am.ik.sluice.gemfire.v1.proto.ReplaceIfResponse;
import am.ik.sluice.gemfire.v1.proto.Value;
import com.google.protobuf.Any;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/**
 * A GemFire for gRPC service for the tests, over regions in memory: the methods the
 * client calls, as the service's reference states them. A region not there fails
 * {@code FAILED_PRECONDITION}; a swap compares the values, {@code Any} by content; a
 * stream's first message is its config alone. A failure can be injected: every call
 * unavailable, or a stream failing after some entries (those before stay written).
 */
public final class MockGemfireServer implements AutoCloseable {

	private final Server server;

	private final Map<String, Map<String, Any>> regions = new ConcurrentHashMap<>();

	private final List<String> regionNames;

	private final AtomicLong calls = new AtomicLong();

	private final AtomicInteger failures = new AtomicInteger();

	private volatile boolean unavailable;

	private volatile int failPutStreamAfter = -1;

	private volatile Consumer<QueryRequest> query = request -> {
	};

	private volatile List<QueryRow> queryRows = List.of();

	private volatile List<String> queryFields = List.of();

	/** Starts on an ephemeral port. */
	public MockGemfireServer(String... regions) throws java.io.IOException {
		this(ServerBuilder.forPort(0), regions);
	}

	public MockGemfireServer(ServerBuilder<?> builder, String... regions) throws java.io.IOException {
		this.regionNames = List.of(regions);
		for (String region : regions) {
			this.regions.put(region, new ConcurrentHashMap<>());
		}
		ServerBuilder<?> serving = builder.addService(new Service());
		this.server = serving.build().start();
	}

	public int port() {
		return this.server.getPort();
	}

	public String address() {
		return "127.0.0.1:" + port();
	}

	public long calls() {
		return this.calls.get();
	}

	public long failures() {
		return this.failures.get();
	}

	public void unavailable(boolean unavailable) {
		this.unavailable = unavailable;
	}

	/** A {@code PutStream} fails after this many entries; -1 never. */
	public void failPutStreamAfter(int entries) {
		this.failPutStreamAfter = entries;
	}

	public void queryAnswer(List<String> fields, List<QueryRow> rows) {
		this.queryFields = fields;
		this.queryRows = rows;
	}

	/** Called on every query. */
	public void onQuery(Consumer<QueryRequest> query) {
		this.query = query;
	}

	/** The region's entries, for assertions. */
	public Map<String, Any> region(String region) {
		Map<String, Any> found = this.regions.get(region);
		if (found == null) {
			throw new IllegalArgumentException("no region " + region);
		}
		return found;
	}

	public List<String> keys(String region) {
		List<String> keys = new ArrayList<>(region(region).keySet());
		keys.sort(Comparator.naturalOrder());
		return keys;
	}

	@Override
	public void close() {
		this.server.shutdownNow();
	}

	private Map<String, Any> regionOf(String name) {
		Map<String, Any> region = this.regions.get(name);
		if (region == null) {
			throw Status.FAILED_PRECONDITION.withDescription("Region not found: " + name).asRuntimeException();
		}
		return region;
	}

	private void available() {
		if (this.unavailable) {
			this.failures.incrementAndGet();
			throw Status.UNAVAILABLE.withDescription("the mock is down").asRuntimeException();
		}
	}

	private static String key(Key key) {
		return key.getString();
	}

	private static Value any(Any value) {
		return Value.newBuilder().setAny(value).build();
	}

	private static Any value(Value value) {
		if (!value.hasAny()) {
			throw Status.INVALID_ARGUMENT.withDescription("no Any value").asRuntimeException();
		}
		return value.getAny();
	}

	private final class Service extends GemFireGrpc.GemFireImplBase {

		@Override
		public void put(PutRequest request, StreamObserver<PutResponse> response) {
			this.reply(response, () -> {
				regionOf(request.getRegionName()).put(key(request.getKey()), value(request.getValue()));
				return PutResponse.getDefaultInstance();
			});
		}

		@Override
		public void get(GetRequest request, StreamObserver<GetResponse> response) {
			this.reply(response, () -> {
				Any found = regionOf(request.getRegionName()).get(key(request.getKey()));
				GetResponse.Builder answer = GetResponse.newBuilder();
				if (found != null) {
					answer.setValue(any(found));
				}
				return answer.build();
			});
		}

		@Override
		public void remove(RemoveRequest request, StreamObserver<RemoveResponse> response) {
			this.reply(response, () -> {
				Any removed = regionOf(request.getRegionName()).remove(key(request.getKey()));
				return RemoveResponse.newBuilder().setRemoved(removed != null).build();
			});
		}

		@Override
		public void containsKey(ContainsKeyRequest request, StreamObserver<ContainsKeyResponse> response) {
			this.reply(response,
					() -> ContainsKeyResponse.newBuilder()
						.setContains(regionOf(request.getRegionName()).containsKey(key(request.getKey())))
						.build());
		}

		@Override
		public void entryCount(EntryCountRequest request, StreamObserver<EntryCountResponse> response) {
			this.reply(response,
					() -> EntryCountResponse.newBuilder().setSize(regionOf(request.getRegionName()).size()).build());
		}

		@Override
		public void putIfAbsent(PutIfAbsentRequest request, StreamObserver<PutIfAbsentResponse> response) {
			this.reply(response, () -> {
				Any previous = regionOf(request.getRegionName()).putIfAbsent(key(request.getKey()),
						value(request.getValue()));
				return PutIfAbsentResponse.newBuilder().setInserted(previous == null).build();
			});
		}

		@Override
		public void replaceIf(ReplaceIfRequest request, StreamObserver<ReplaceIfResponse> response) {
			this.reply(response, () -> {
				boolean[] replaced = new boolean[1];
				regionOf(request.getRegionName()).computeIfPresent(key(request.getKey()), (k, current) -> {
					if (current.equals(value(request.getExpectedValue()))) {
						replaced[0] = true;
						return value(request.getValue());
					}
					return current;
				});
				return ReplaceIfResponse.newBuilder().setReplaced(replaced[0]).build();
			});
		}

		@Override
		public StreamObserver<PutStreamRequest> putStream(StreamObserver<PutStreamResponse> response) {
			return new StreamObserver<>() {

				private @org.jspecify.annotations.Nullable Map<String, Any> region;

				private int entries;

				@Override
				public void onNext(PutStreamRequest request) {
					try {
						if (request.hasConfig()) {
							region = regionOf(request.getConfig().getRegionName());
						}
						if (region == null) {
							throw Status.INVALID_ARGUMENT.withDescription("no config").asRuntimeException();
						}
						for (Entry entry : request.getEntriesList()) {
							if (failPutStreamAfter >= 0 && entries++ >= failPutStreamAfter) {
								throw Status.UNAVAILABLE.withDescription("the stream failed midway")
									.asRuntimeException();
							}
							region.put(key(entry.getKey()), value(entry.getValue()));
						}
					}
					catch (RuntimeException e) {
						response.onError(e);
					}
				}

				@Override
				public void onError(Throwable t) {
					// the client gave up: entries already applied stay
				}

				@Override
				public void onCompleted() {
					response.onNext(PutStreamResponse.getDefaultInstance());
					response.onCompleted();
				}

			};
		}

		@Override
		public StreamObserver<GetStreamRequest> getStream(StreamObserver<GetStreamResponse> response) {
			return new StreamObserver<>() {

				private @org.jspecify.annotations.Nullable Map<String, Any> region;

				@Override
				public void onNext(GetStreamRequest request) {
					if (request.hasConfig()) {
						region = regionOf(request.getConfig().getRegionName());
					}
					if (region == null) {
						throw Status.INVALID_ARGUMENT.withDescription("no config").asRuntimeException();
					}
					List<Entry> found = new ArrayList<>();
					for (Key key : request.getKeysList()) {
						Any value = region.get(key(key));
						if (value != null) {
							found.add(Entry.newBuilder().setKey(key).setValue(any(value)).build());
						}
					}
					if (!found.isEmpty()) {
						response.onNext(GetStreamResponse.newBuilder().addAllEntries(found).build());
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

		@Override
		public StreamObserver<RemoveStreamRequest> removeStream(StreamObserver<RemoveStreamResponse> response) {
			return new StreamObserver<>() {

				private @org.jspecify.annotations.Nullable Map<String, Any> region;

				@Override
				public void onNext(RemoveStreamRequest request) {
					if (request.hasConfig()) {
						region = regionOf(request.getConfig().getRegionName());
					}
					if (region == null) {
						throw Status.INVALID_ARGUMENT.withDescription("no config").asRuntimeException();
					}
					for (Key key : request.getKeysList()) {
						region.remove(key(key));
					}
				}

				@Override
				public void onError(Throwable t) {
				}

				@Override
				public void onCompleted() {
					response.onNext(RemoveStreamResponse.getDefaultInstance());
					response.onCompleted();
				}

			};
		}

		@Override
		public void keySetStream(KeySetStreamRequest request, StreamObserver<KeySetStreamResponse> response) {
			this.reply(response,
					() -> KeySetStreamResponse.newBuilder()
						.addAllKeys(regionOf(request.getRegionName()).keySet()
							.stream()
							.map(name -> Key.newBuilder().setString(name).build())
							.toList())
						.build());
		}

		@Override
		public void query(QueryRequest request, StreamObserver<QueryResponse> response) {
			this.reply(response, () -> {
				query.accept(request);
				QueryResponse.Builder answer = QueryResponse.newBuilder().addAllFieldNames(queryFields);
				if (!queryRows.isEmpty()) {
					answer.addAllRows(queryRows);
				}
				return answer.build();
			});
		}

		/** One answer, or the failure as an error; every call is counted. */
		private <T> void reply(StreamObserver<T> response, java.util.function.Supplier<T> body) {
			calls.incrementAndGet();
			try {
				available();
				response.onNext(body.get());
				response.onCompleted();
			}
			catch (RuntimeException e) {
				response.onError(e);
			}
		}

	}

	static ServerBuilder<?> plain() {
		return ServerBuilder.forPort(0);
	}

}
