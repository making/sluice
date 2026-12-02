package am.ik.sluice.client.gemfire;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.jspecify.annotations.Nullable;

import am.ik.sluice.gemfire.v1.proto.ContainsKeyRequest;
import am.ik.sluice.gemfire.v1.proto.Entry;
import am.ik.sluice.gemfire.v1.proto.EntryCountRequest;
import am.ik.sluice.gemfire.v1.proto.GemFireGrpc;
import am.ik.sluice.gemfire.v1.proto.GetRequest;
import am.ik.sluice.gemfire.v1.proto.GetResponse;
import am.ik.sluice.gemfire.v1.proto.GetStreamRequest;
import am.ik.sluice.gemfire.v1.proto.GetStreamResponse;
import am.ik.sluice.gemfire.v1.proto.Key;
import am.ik.sluice.gemfire.v1.proto.KeySetStreamRequest;
import am.ik.sluice.gemfire.v1.proto.KeySetStreamResponse;
import am.ik.sluice.gemfire.v1.proto.PutIfAbsentRequest;
import am.ik.sluice.gemfire.v1.proto.PutStreamRequest;
import am.ik.sluice.gemfire.v1.proto.PutStreamResponse;
import am.ik.sluice.gemfire.v1.proto.QueryRequest;
import am.ik.sluice.gemfire.v1.proto.QueryResponse;
import am.ik.sluice.gemfire.v1.proto.QueryRow;
import am.ik.sluice.gemfire.v1.proto.QueryValue;
import am.ik.sluice.gemfire.v1.proto.ReplaceIfRequest;
import am.ik.sluice.gemfire.v1.proto.StreamConfig;
import am.ik.sluice.gemfire.v1.proto.Value;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

/**
 * The calls to the servers. Each goes round them, a server failing set aside a while
 * (tried after the others), and moves to the next when its request never left, or when
 * sending it twice harms nothing (all but the swaps) and its connection failed or the
 * server said it is unavailable. A call ends once nothing moved for the timeout: no
 * answer to a unary one, no message of a stream. A call timing out on a server has the
 * next one open a new connection to it.
 * <p>
 * Values are {@code google.protobuf.Any}: a value of any type a region holds.
 */
public final class GemfireCluster implements AutoCloseable {

	/** The most bytes of keys and values one message of a stream carries. */
	private static final int CHUNK_BYTES = 1 << 20;

	/** What a key or an entry adds to a message besides its bytes. */
	private static final int ITEM_BYTES = 16;

	private final GemfireTransport transport;

	private final ServerList servers;

	private final @Nullable LocatorFollower follower;

	/** Where the next call starts going round. */
	private final AtomicInteger next = new AtomicInteger();

	private GemfireCluster(GemfireTransport transport, ServerList servers, @Nullable LocatorFollower follower) {
		this.transport = transport;
		this.servers = servers;
		this.follower = follower;
	}

	/**
	 * A client of the cluster; it connects on the first call, the discovery (with
	 * locators) at once in the background.
	 */
	public static GemfireCluster open(GemfireSettings settings) {
		GemfireTransport transport = new GemfireTransport(settings);
		ServerList servers = new ServerList();
		LocatorFollower follower = null;
		if (settings.locators().isEmpty()) {
			List<GemfireNode> nodes = settings.servers()
				.stream()
				.map(address -> new GemfireNode(address, transport))
				.toList();
			servers.publish(nodes, "");
		}
		else {
			follower = new LocatorFollower(settings.label(), settings.locators(), transport, servers);
			follower.start();
		}
		return new GemfireCluster(transport, servers, follower);
	}

	/** The value of {@code key}; empty when absent. */
	public Optional<Any> get(String region, String key) throws GemfireException {
		GetResponse answer = call(Retry.IDEMPOTENT, stubs -> stubs.blocking()
			.get(GetRequest.newBuilder().setRegionName(region).setKey(stringKey(key)).build()));
		if (!answer.hasValue() || !answer.getValue().hasAny()) {
			return Optional.empty();
		}
		return Optional.of(answer.getValue().getAny());
	}

	/** The values of the keys; the absent ones are not. */
	public List<Entry> getAll(String region, List<String> keys) throws GemfireException {
		if (keys.isEmpty()) {
			return List.of();
		}
		List<GetStreamRequest> messages = new ArrayList<>();
		messages.add(GetStreamRequest.newBuilder().setConfig(StreamConfig.newBuilder().setRegionName(region)).build());
		for (List<Key> chunk : chunks(keys, key -> key.length(), GemfireCluster::stringKey)) {
			messages.add(GetStreamRequest.newBuilder().addAllKeys(chunk).build());
		}
		return call(Retry.IDEMPOTENT, stubs -> {
			CompletableFuture<List<Entry>> answer = new CompletableFuture<>();
			List<Entry> found = new ArrayList<>();
			StreamObserver<GetStreamRequest> requests = stubs.async().getStream(new StreamObserver<>() {

				@Override
				public void onNext(GetStreamResponse response) {
					found.addAll(response.getEntriesList());
				}

				@Override
				public void onError(Throwable t) {
					answer.completeExceptionally(t);
				}

				@Override
				public void onCompleted() {
					answer.complete(found);
				}

			});
			try {
				for (GetStreamRequest message : messages) {
					requests.onNext(message);
				}
				requests.onCompleted();
			}
			catch (RuntimeException e) {
				requests.onError(e);
			}
			return await(answer);
		});
	}

	/** Writes the entries; a resend writes the same entries again. */
	public void putAll(String region, List<AnyEntry> entries) throws GemfireException {
		if (entries.isEmpty()) {
			return;
		}
		List<PutStreamRequest> messages = new ArrayList<>();
		messages.add(PutStreamRequest.newBuilder().setConfig(StreamConfig.newBuilder().setRegionName(region)).build());
		for (List<Entry> chunk : chunks(entries, entry -> entry.key().length() + entry.value().getSerializedSize(),
				entry -> Entry.newBuilder().setKey(stringKey(entry.key())).setValue(any(entry.value())).build())) {
			messages.add(PutStreamRequest.newBuilder().addAllEntries(chunk).build());
		}
		call(Retry.IDEMPOTENT, stubs -> {
			CompletableFuture<PutStreamResponse> answer = new CompletableFuture<>();
			StreamObserver<PutStreamRequest> requests = stubs.async().putStream(new StreamObserver<>() {

				@Override
				public void onNext(PutStreamResponse response) {
					answer.complete(response);
				}

				@Override
				public void onError(Throwable t) {
					answer.completeExceptionally(t);
				}

				@Override
				public void onCompleted() {
					answer.complete(PutStreamResponse.getDefaultInstance());
				}

			});
			try {
				for (PutStreamRequest message : messages) {
					requests.onNext(message);
				}
				requests.onCompleted();
			}
			catch (RuntimeException e) {
				requests.onError(e);
			}
			return await(answer);
		});
	}

	/** Whether the value was written: only while the key was absent. */
	public boolean putIfAbsent(String region, String key, Any value) throws GemfireException {
		return call(Retry.UNSENT,
				stubs -> stubs.blocking()
					.putIfAbsent(PutIfAbsentRequest.newBuilder()
						.setRegionName(region)
						.setKey(stringKey(key))
						.setValue(any(value))
						.build())
					.getInserted());
	}

	/** Whether the value was written: only while the key held {@code expected}. */
	public boolean replaceIf(String region, String key, Any expected, Any value) throws GemfireException {
		return call(Retry.UNSENT,
				stubs -> stubs.blocking()
					.replaceIf(ReplaceIfRequest.newBuilder()
						.setRegionName(region)
						.setKey(stringKey(key))
						.setValue(any(value))
						.setExpectedValue(any(expected))
						.build())
					.getReplaced());
	}

	/** Whether {@code key} is there. */
	public boolean containsKey(String region, String key) throws GemfireException {
		return call(Retry.IDEMPOTENT,
				stubs -> stubs.blocking()
					.containsKey(ContainsKeyRequest.newBuilder().setRegionName(region).setKey(stringKey(key)).build())
					.getContains());
	}

	/** The region's entry count. */
	public long entryCount(String region) throws GemfireException {
		return call(Retry.IDEMPOTENT,
				stubs -> stubs.blocking()
					.entryCount(EntryCountRequest.newBuilder().setRegionName(region).build())
					.getSize());
	}

	/** The region's string keys. */
	public List<String> keys(String region) throws GemfireException {
		return call(Retry.IDEMPOTENT, stubs -> {
			Iterator<KeySetStreamResponse> batches = stubs.blocking()
				.keySetStream(KeySetStreamRequest.newBuilder().setRegionName(region).build());
			List<String> keys = new ArrayList<>();
			while (batches.hasNext()) {
				for (Key key : batches.next().getKeysList()) {
					if (key.hasString()) {
						keys.add(key.getString());
					}
				}
			}
			return keys;
		});
	}

	/** Runs an OQL query. */
	public QueryRows query(String oql, List<Value> parameters) throws GemfireException {
		QueryRequest request = QueryRequest.newBuilder().setQuery(oql).addAllParameters(parameters).build();
		return call(Retry.IDEMPOTENT, stubs -> {
			Iterator<QueryResponse> answers = stubs.blocking().query(request);
			List<String> names = List.of();
			List<List<QueryValue>> rows = new ArrayList<>();
			boolean first = true;
			while (answers.hasNext()) {
				QueryResponse answer = answers.next();
				if (first) {
					names = List.copyOf(answer.getFieldNamesList());
					first = false;
				}
				for (QueryRow row : answer.getRowsList()) {
					rows.add(List.copyOf(row.getFieldsList()));
				}
			}
			return new QueryRows(names, rows);
		});
	}

	/** Why there are no servers, when there are none. */
	public String noServers() {
		return this.servers.why();
	}

	@Override
	public void close() {
		LocatorFollower follower = this.follower;
		if (follower != null) {
			follower.stop();
		}
		for (GemfireNode node : this.servers.nodes()) {
			node.close();
		}
	}

	private <R> R call(Retry retry, Attempt<R> attempt) throws GemfireException {
		Duration timeout = this.transport.timeout;
		long deadline = System.nanoTime() + timeout.toNanos();
		List<GemfireNode> nodes = this.servers.await(timeout);
		int start = this.next.getAndIncrement();
		Instant now = Instant.now();
		List<GemfireNode> ready = new ArrayList<>(nodes.size());
		List<GemfireNode> aside = new ArrayList<>(nodes.size());
		for (int i = 0; i < nodes.size(); i++) {
			GemfireNode node = nodes.get(Math.floorMod(start + i, nodes.size()));
			(node.aside(now) ? aside : ready).add(node);
		}
		ready.addAll(aside);
		List<String> failures = new ArrayList<>();
		for (GemfireNode node : ready) {
			long left = deadline - System.nanoTime();
			if (left <= 0) {
				break;
			}
			GemfireNode.Connection connection = node.channel();
			Stubs stubs = new Stubs(
					GemFireGrpc.newBlockingStub(connection.channel()).withDeadlineAfter(left, TimeUnit.NANOSECONDS),
					GemFireGrpc.newStub(connection.channel()).withDeadlineAfter(left, TimeUnit.NANOSECONDS));
			try {
				R result = attempt.run(stubs);
				node.answered();
				return result;
			}
			catch (StatusRuntimeException e) {
				switch (Failure.of(e)) {
					case ANSWERED -> {
						node.answered();
						throw new GemfireException(describe(node.address, e), e);
					}
					case TIMED_OUT -> {
						node.renew(connection.generation());
						node.failed();
						throw new GemfireException(node.address + ": no answer within " + timeout, e);
					}
					case UNSENT -> {
						node.failed();
						failures.add(describe(node.address, e));
					}
					case LOST -> {
						node.failed();
						if (retry == Retry.IDEMPOTENT) {
							failures.add(describe(node.address, e));
						}
						else {
							throw new GemfireException(describe(node.address, e), e);
						}
					}
				}
			}
		}
		throw new GemfireException(failures.isEmpty() ? "no answer within " + timeout : String.join("; ", failures));
	}

	private static <T> T await(CompletableFuture<T> future) {
		boolean interrupted = false;
		try {
			while (true) {
				try {
					return future.get();
				}
				catch (InterruptedException e) {
					interrupted = true;
				}
			}
		}
		catch (ExecutionException e) {
			if (e.getCause() instanceof RuntimeException runtime) {
				throw runtime;
			}
			throw new IllegalStateException(e.getCause());
		}
		finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/** A key and the value it is to hold. */
	public record AnyEntry(String key, Any value) {
	}

	/** The rows of a query, and their field names. */
	public record QueryRows(List<String> fieldNames, List<List<QueryValue>> rows) {
	}

	/** The stubs of one attempt, both under its deadline. */
	private record Stubs(GemFireGrpc.GemFireBlockingStub blocking, GemFireGrpc.GemFireStub async) {
	}

	@FunctionalInterface
	private interface Attempt<R> {

		R run(Stubs stubs);

	}

	/** Whether a call may go to another server once its request may have left. */
	private enum Retry {

		/** Sending it twice harms nothing. */
		IDEMPOTENT,
		/** Only when it never left: a swap. */
		UNSENT,

	}

	/** Why an attempt failed. */
	private enum Failure {

		/** The server answered with an error: another would too. */
		ANSWERED,
		/** The request never left: no connection. */
		UNSENT,
		/**
		 * The request may have left: the connection failed, or the server is unavailable.
		 */
		LOST,
		/** The deadline passed. */
		TIMED_OUT;

		static Failure of(StatusRuntimeException e) {
			Status.Code code = e.getStatus().getCode();
			if (code == Status.Code.DEADLINE_EXCEEDED) {
				return TIMED_OUT;
			}
			if (code == Status.Code.UNAVAILABLE && connectFailure(e)) {
				return UNSENT;
			}
			return e.getCause() != null || code == Status.Code.UNAVAILABLE ? LOST : ANSWERED;
		}

		/** Whether the failure was the connection never opening. */
		private static boolean connectFailure(Throwable e) {
			for (Throwable cause = e; cause != null; cause = cause.getCause()) {
				if (cause instanceof java.net.ConnectException
						|| cause instanceof java.nio.channels.UnresolvedAddressException) {
					return true;
				}
				String message = cause.getMessage();
				if (message != null
						&& (message.contains("Connection refused") || message.contains("Failed to connect"))) {
					return true;
				}
			}
			return false;
		}

	}

	private static Key stringKey(String key) {
		return Key.newBuilder().setString(key).build();
	}

	private static Value any(Any any) {
		return Value.newBuilder().setAny(any).build();
	}

	private static <T, R> List<List<R>> chunks(List<T> items, java.util.function.ToIntFunction<T> bytes,
			java.util.function.Function<T, R> mapped) {
		List<List<R>> chunks = new ArrayList<>();
		List<R> chunk = new ArrayList<>();
		int size = 0;
		for (T item : items) {
			int itemBytes = bytes.applyAsInt(item) + ITEM_BYTES;
			if (!chunk.isEmpty() && size + itemBytes > CHUNK_BYTES) {
				chunks.add(chunk);
				chunk = new ArrayList<>();
				size = 0;
			}
			chunk.add(mapped.apply(item));
			size += itemBytes;
		}
		if (!chunk.isEmpty()) {
			chunks.add(chunk);
		}
		return chunks;
	}

	private static String describe(String address, StatusRuntimeException e) {
		StringBuilder why = new StringBuilder(address).append(": ").append(e.getStatus().getCode());
		String message = e.getStatus().getDescription();
		if (message != null && !message.isEmpty()) {
			why.append(": ").append(message);
		}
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
