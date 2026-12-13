/*
 * Copyright (c) 2026 -      bosonnetwork.io
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package io.bosonnetwork.higgs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.FutureInternal;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.HttpResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.bosonnetwork.Id;
import io.bosonnetwork.Subscription;
import io.bosonnetwork.SubscriptionListener;
import io.bosonnetwork.Value;
import io.bosonnetwork.crypto.Signature;
import io.bosonnetwork.higgs.exceptions.HiggsException;
import io.bosonnetwork.json.Json;
import io.bosonnetwork.vertx.ContextualFuture;
import io.bosonnetwork.vertx.VertxContext;

public class GatewaySubscriptionsTest {
	private static final long TIMEOUT_SECONDS = 10;

	private Vertx vertx;

	@BeforeEach
	void setUp() {
		Json.initializeBosonJsonModule();
		vertx = Vertx.vertx();
	}

	@AfterEach
	void tearDown() throws Exception {
		if (vertx != null) {
			vertx.close().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		}
	}

	@Test
	void testSubscribeCancelAndListenerConfinementWithForeignTransport() throws Exception {
		VertxContext subsCtx = VertxContext.ofNew(vertx);
		VertxContext callerCtx = VertxContext.ofNew(vertx);
		VertxContext transportCtx = VertxContext.ofNew(vertx);

		Signature.KeyPair key = Signature.KeyPair.random();
		Id targetId = Id.of(key.publicKey().bytes());
		Value value = Value.signedBuilder()
				.key(key)
				.sequenceNumber(1)
				.data("hello".getBytes(StandardCharsets.UTF_8))
				.build();

		FakeStream stream = new FakeStream(200, null);
		AtomicReference<Context> subscribeCallCtx = new AtomicReference<>();
		AtomicReference<Context> unsubscribeCallCtx = new AtomicReference<>();

		GatewaySubscriptions.Transport transport = new GatewaySubscriptions.Transport() {
			@Override
			public Future<HttpResponse<Buffer>> subscribe(JsonObject body) {
				subscribeCallCtx.set(Vertx.currentContext());
				return transportCtx.call(() -> transportCtx.succeededFuture(acceptedResponse(body)));
			}

			@Override
			public Future<HttpResponse<Buffer>> unsubscribe(String kind, Id id) {
				unsubscribeCallCtx.set(Vertx.currentContext());
				return transportCtx.call(() -> transportCtx.succeededFuture(statusResponse(204, null)));
			}

			@Override
			public Future<HttpResponse<Buffer>> deleteStream() {
				return transportCtx.call(() -> transportCtx.succeededFuture(statusResponse(204, null)));
			}

			@Override
			public Future<HttpClientResponse> openStream(String lastEventId) {
				return transportCtx.call(() -> transportCtx.succeededFuture(stream.response()));
			}
		};

		GatewaySubscriptions subs = new GatewaySubscriptions(subsCtx, transport, 5_000);
		List<Context> statusContexts = new CopyOnWriteArrayList<>();
		List<Context> updateContexts = new CopyOnWriteArrayList<>();
		CountDownLatch updateReceived = new CountDownLatch(1);
		AtomicReference<Value> receivedValue = new AtomicReference<>();

		SubscriptionListener<Value> listener = new SubscriptionListener<>() {
			@Override
			public void onUpdate(Value record) {
				updateContexts.add(Vertx.currentContext());
				receivedValue.set(record);
				updateReceived.countDown();
			}

			@Override
			public void onStatusChange(int subscribedNodes) {
				statusContexts.add(Vertx.currentContext());
			}
		};

		CompletableFuture<Subscription> subscribeResult = new CompletableFuture<>();
		AtomicReference<Context> subscribeCompletionCtx = new AtomicReference<>();
		AtomicReference<Context> internalFutureCtx = new AtomicReference<>();

		callerCtx.run(() -> {
			Future<Subscription> internalFuture = subs.subscribe(GatewaySubscriptions.Kind.VALUE, targetId, -1, listener);
			internalFutureCtx.set(((FutureInternal<?>) internalFuture).context());
			ContextualFuture.ofCaller(internalFuture).whenComplete((sub, err) -> {
				subscribeCompletionCtx.set(Vertx.currentContext());
				if (err != null) {
					subscribeResult.completeExceptionally(err);
				} else {
					subscribeResult.complete(sub);
				}
			});
		});

		assertTrue(stream.awaitResumed(TIMEOUT_SECONDS, TimeUnit.SECONDS), "stream should be opened and resumed");

		// Deliver SSE events from a foreign event-loop context to verify confinement onto subsCtx.
		transportCtx.run(() -> stream.emitChunk(
				sseEvent("1", "status", new JsonObject()
						.put("kind", "value")
						.put("id", targetId.toString())
						.put("subscribedNodes", 3))
						+ sseEvent("2", "update", new JsonObject()
						.put("kind", "value")
						.put("id", targetId.toString())
						.put("record", JsonObject.mapFrom(value)))));

		Subscription subscription = subscribeResult.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertTrue(updateReceived.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "value update should be delivered");

		assertSame(subsCtx.context(), subscribeCallCtx.get());
		assertSame(subsCtx.context(), internalFutureCtx.get());
		assertSame(callerCtx.context(), subscribeCompletionCtx.get());
		assertEquals(1, statusContexts.size());
		assertSame(subsCtx.context(), statusContexts.get(0));
		assertEquals(1, updateContexts.size());
		assertSame(subsCtx.context(), updateContexts.get(0));
		assertEquals(value, receivedValue.get());
		assertEquals(3, subscription.getSubscribedNodes());
		assertFalse(subscription.isCancelled());

		CompletableFuture<Void> cancelResult = new CompletableFuture<>();
		AtomicReference<Context> cancelCompletionCtx = new AtomicReference<>();
		callerCtx.run(() -> subscription.cancel().whenComplete((v, err) -> {
			cancelCompletionCtx.set(Vertx.currentContext());
			if (err != null) {
				cancelResult.completeExceptionally(err);
			} else {
				cancelResult.complete(null);
			}
		}));

		cancelResult.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertTrue(subscription.isCancelled());
		assertSame(subsCtx.context(), unsubscribeCallCtx.get());
		assertSame(callerCtx.context(), cancelCompletionCtx.get());

		subs.stop().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
	}

	@Test
	void testCrossContextStreamDropAndReconnectRunOnBoundContext() throws Exception {
		VertxContext subsCtx = VertxContext.ofNew(vertx);
		VertxContext otherCtx = VertxContext.ofNew(vertx);
		Id targetId = Id.random();

		FakeStream firstStream = new FakeStream(200, null);
		FakeStream secondStream = new FakeStream(200, null);
		AtomicInteger openCount = new AtomicInteger();
		AtomicReference<String> reconnectLastEventId = new AtomicReference<>();
		AtomicReference<Context> reconnectOpenCtx = new AtomicReference<>();

		GatewaySubscriptions.Transport transport = new GatewaySubscriptions.Transport() {
			@Override
			public Future<HttpResponse<Buffer>> subscribe(JsonObject body) {
				return Future.succeededFuture(acceptedResponse(body));
			}

			@Override
			public Future<HttpResponse<Buffer>> unsubscribe(String kind, Id id) {
				return Future.succeededFuture(statusResponse(204, null));
			}

			@Override
			public Future<HttpResponse<Buffer>> deleteStream() {
				return Future.succeededFuture(statusResponse(204, null));
			}

			@Override
			public Future<HttpClientResponse> openStream(String lastEventId) {
				int attempt = openCount.incrementAndGet();
				if (attempt == 1) {
					return Future.succeededFuture(firstStream.response());
				}
				reconnectLastEventId.set(lastEventId);
				reconnectOpenCtx.set(Vertx.currentContext());
				return Future.succeededFuture(secondStream.response());
			}
		};

		GatewaySubscriptions subs = new GatewaySubscriptions(subsCtx, transport, 5_000);
		List<Integer> statuses = new CopyOnWriteArrayList<>();
		List<Context> statusContexts = new CopyOnWriteArrayList<>();
		CountDownLatch disconnected = new CountDownLatch(1);
		CountDownLatch restored = new CountDownLatch(1);

		SubscriptionListener<Value> listener = new SubscriptionListener<>() {
			@Override
			public void onUpdate(Value record) {
			}

			@Override
			public void onStatusChange(int subscribedNodes) {
				statuses.add(subscribedNodes);
				statusContexts.add(Vertx.currentContext());
				if (subscribedNodes == 0) {
					disconnected.countDown();
				} else if (statuses.size() >= 3) {
					restored.countDown();
				}
			}
		};

		Future<Subscription> subFuture = subs.subscribe(GatewaySubscriptions.Kind.VALUE, targetId, -1, listener);
		assertTrue(firstStream.awaitResumed(TIMEOUT_SECONDS, TimeUnit.SECONDS));

		// Instruct client to use the minimum 500ms reconnect retry and emit initial status with event id.
		otherCtx.run(() -> firstStream.emitChunk(
				"retry: 500\n\n"
						+ sseEvent("42", "status", new JsonObject()
						.put("kind", "value")
						.put("id", targetId.toString())
						.put("subscribedNodes", 2))));

		subFuture.toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

		// End the first stream from a different Vert.x context.
		otherCtx.run(firstStream::emitEnd);
		assertTrue(disconnected.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "disconnect status 0 should be reported");
		assertTrue(firstStream.wasReset(), "dropped stream should reset its request");

		assertTrue(secondStream.awaitResumed(TIMEOUT_SECONDS, TimeUnit.SECONDS), "reader should reconnect");
		assertTrue(restored.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "standing status should be restored");

		assertEquals("42", reconnectLastEventId.get());
		assertSame(subsCtx.context(), reconnectOpenCtx.get());
		assertEquals(List.of(2, 0, 2), statuses);
		for (Context ctx : statusContexts) {
			assertSame(subsCtx.context(), ctx);
		}

		subs.stop().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertTrue(secondStream.wasReset());
	}

	@Test
	void testFirstTimerIdZeroIsCancelledForWatchdogAndGrace() throws Exception {
		// Case 1: Fresh Vertx allocates timer ID 0 to watchdogTimer on opened().
		Vertx freshWatchdogVertx = Vertx.vertx();
		try {
			VertxContext subsCtx = VertxContext.ofNew(freshWatchdogVertx);
			FakeStream stream = new FakeStream(200, null);
			GatewaySubscriptions subs = new GatewaySubscriptions(subsCtx, new GatewaySubscriptions.Transport() {
				@Override
				public Future<HttpResponse<Buffer>> subscribe(JsonObject body) {
					return Future.succeededFuture(acceptedResponse(body));
				}

				@Override
				public Future<HttpResponse<Buffer>> unsubscribe(String kind, Id id) {
					return Future.succeededFuture(statusResponse(204, null));
				}

				@Override
				public Future<HttpResponse<Buffer>> deleteStream() {
					return Future.succeededFuture(statusResponse(204, null));
				}

				@Override
				public Future<HttpClientResponse> openStream(String lastEventId) {
					return Future.succeededFuture(stream.response());
				}
			}, 5_000);

			Id id = Id.random();
			Future<Subscription> subFuture = subs.subscribe(GatewaySubscriptions.Kind.VALUE, id, -1, noopListener());
			assertTrue(stream.awaitResumed(TIMEOUT_SECONDS, TimeUnit.SECONDS));
			stream.emitChunk(sseEvent("1", "status", new JsonObject()
					.put("kind", "value")
					.put("id", id.toString())
					.put("subscribedNodes", 1)));
			subFuture.toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

			subs.stop().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertFalse(freshWatchdogVertx.cancelTimer(0L),
					"watchdogTimer with ID 0 should already have been cancelled by stop()");
		} finally {
			freshWatchdogVertx.close().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		}

		// Case 2: Fresh Vertx allocates timer ID 0 to graceTimer when first subscribe is refused
		// and dropped; a second subscribe must cancel timer ID 0 so deleteStream is never called.
		Vertx graceZeroVertx = Vertx.vertx();
		try {
			VertxContext subsCtx = VertxContext.ofNew(graceZeroVertx);
			AtomicInteger postCalls = new AtomicInteger();
			AtomicInteger deleteCalls = new AtomicInteger();
			FakeStream stream = new FakeStream(200, null);

			GatewaySubscriptions subs = new GatewaySubscriptions(subsCtx, new GatewaySubscriptions.Transport() {
				@Override
				public Future<HttpResponse<Buffer>> subscribe(JsonObject body) {
					if (postCalls.incrementAndGet() == 1) {
						JsonObject refused = new JsonObject().put("targets",
								new JsonArray().add(new JsonObject().put("accepted", false).put("reason", "limit")));
						return Future.succeededFuture(statusResponse(200, refused));
					}
					return Future.succeededFuture(acceptedResponse(body));
				}

				@Override
				public Future<HttpResponse<Buffer>> unsubscribe(String kind, Id id) {
					return Future.succeededFuture(statusResponse(204, null));
				}

				@Override
				public Future<HttpResponse<Buffer>> deleteStream() {
					deleteCalls.incrementAndGet();
					return Future.succeededFuture(statusResponse(204, null));
				}

				@Override
				public Future<HttpClientResponse> openStream(String lastEventId) {
					return Future.succeededFuture(stream.response());
				}
			}, 150);

			Future<Subscription> refused = subs.subscribe(GatewaySubscriptions.Kind.VALUE, Id.random(), -1, noopListener());
			assertSame(subsCtx.context(), ((FutureInternal<?>) refused).context());
			ExecutionException err = assertThrows(ExecutionException.class,
					() -> refused.toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
			assertEquals(403, assertInstanceOf(HiggsException.class, err.getCause()).getStatus());

			// Immediately re-subscribe before the 150ms grace timer (timer ID 0) fires.
			Id secondId = Id.random();
			Future<Subscription> second = subs.subscribe(GatewaySubscriptions.Kind.VALUE, secondId, -1, noopListener());
			assertTrue(stream.awaitResumed(TIMEOUT_SECONDS, TimeUnit.SECONDS));
			stream.emitChunk(sseEvent("1", "status", new JsonObject()
					.put("kind", "value")
					.put("id", secondId.toString())
					.put("subscribedNodes", 1)));
			second.toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

			// Wait beyond the 150ms grace period to prove timer ID 0 was cancelled and did not delete the stream.
			CountDownLatch waited = new CountDownLatch(1);
			graceZeroVertx.setTimer(300, id -> waited.countDown());
			assertTrue(waited.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
			assertEquals(0, deleteCalls.get(), "cancelled grace timer (ID 0) must not delete the stream");

			subs.stop().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		} finally {
			graceZeroVertx.close().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		}
	}

	@Test
	void testHiggsNodeStartsFromDuplicatedContextAndHonorsCallerContext() throws Exception {
		Id gatewayPeerId = Id.random();
		Id gatewayNodeId = Id.random();
		Signature.KeyPair valueKey = Signature.KeyPair.random();
		Id valueId = Id.of(valueKey.publicKey().bytes());
		Value value = Value.signedBuilder()
				.key(valueKey)
				.sequenceNumber(1)
				.data("sse-payload".getBytes(StandardCharsets.UTF_8))
				.build();

		AtomicReference<HttpServerResponse> sseResponseRef = new AtomicReference<>();
		CountDownLatch sseConnected = new CountDownLatch(1);
		CountDownLatch streamDeleted = new CountDownLatch(1);

		HttpServer server = vertx.createHttpServer().requestHandler(req -> {
			String path = req.path();
			if (path.equals("/v1/info")) {
				req.response()
						.putHeader("Content-Type", "application/json")
						.end(new JsonObject()
								.put("peerId", gatewayPeerId.toString())
								.put("nodeId", gatewayNodeId.toString())
								.put("version", "Orca/2")
								.encode());
			} else if (path.equals("/v1/subscriptions") && req.method() == HttpMethod.POST) {
				req.bodyHandler(buf -> {
					JsonObject body = buf.toJsonObject();
					JsonArray targets = body.getJsonArray("targets");
					JsonArray results = new JsonArray();
					for (int i = 0; i < targets.size(); i++) {
						results.add(new JsonObject().put("accepted", true));
					}
					req.response()
							.putHeader("Content-Type", "application/json")
							.end(new JsonObject().put("targets", results).encode());
				});
			} else if (path.equals("/v1/subscriptions/events") && req.method() == HttpMethod.GET) {
				HttpServerResponse res = req.response();
				res.setChunked(true);
				res.putHeader("Content-Type", "text/event-stream");
				sseResponseRef.set(res);
				res.write(sseEvent("1", "status", new JsonObject()
						.put("kind", "value")
						.put("id", valueId.toString())
						.put("subscribedNodes", 2)));
				sseConnected.countDown();
			} else if (path.startsWith("/v1/subscriptions/value/") && req.method() == HttpMethod.DELETE) {
				req.response().setStatusCode(204).end();
			} else if (path.equals("/v1/subscriptions") && req.method() == HttpMethod.DELETE) {
				streamDeleted.countDown();
				req.response().setStatusCode(204).end();
			} else {
				req.response().setStatusCode(404).end();
			}
		}).listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

		HiggsNode node = HiggsNode.builder()
				.vertx(vertx)
				.userKey(Signature.KeyPair.random())
				.deviceKey(Signature.KeyPair.random())
				.gatewayPeerId(gatewayPeerId)
				.gatewayUrl("http://127.0.0.1:" + server.actualPort())
				.subscriptionGracePeriod(5_000)
				.build();

		try {
			// Start HiggsNode from a DuplicatedContext to ensure GatewaySubscriptions does not capture it.
			VertxContext startRoot = VertxContext.ofNew(vertx);
			ContextInternal duplicatedStartCtx = ((ContextInternal) startRoot.context()).duplicate();
			CompletableFuture<Void> started = new CompletableFuture<>();
			duplicatedStartCtx.runOnContext(v -> node.start().whenComplete((r, err) -> {
				if (err != null) {
					started.completeExceptionally(err);
				} else {
					started.complete(null);
				}
			}));
			started.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

			VertxContext callerCtx = VertxContext.ofNew(vertx);
			AtomicReference<Context> statusCtx = new AtomicReference<>();
			AtomicReference<Context> updateCtx = new AtomicReference<>();
			CountDownLatch updateReceived = new CountDownLatch(1);
			AtomicReference<Context> subscribeCallerCtx = new AtomicReference<>();
			CompletableFuture<Subscription> subResult = new CompletableFuture<>();

			callerCtx.run(() -> node.subscribeValue(valueId, new SubscriptionListener<>() {
				@Override
				public void onUpdate(Value record) {
					updateCtx.set(Vertx.currentContext());
					updateReceived.countDown();
				}

				@Override
				public void onStatusChange(int subscribedNodes) {
					statusCtx.set(Vertx.currentContext());
				}
			}).whenComplete((sub, err) -> {
				subscribeCallerCtx.set(Vertx.currentContext());
				if (err != null) {
					subResult.completeExceptionally(err);
				} else {
					subResult.complete(sub);
				}
			}));

			Subscription subscription = subResult.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertTrue(sseConnected.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

			sseResponseRef.get().write(sseEvent("2", "update", new JsonObject()
					.put("kind", "value")
					.put("id", valueId.toString())
					.put("record", JsonObject.mapFrom(value))));
			assertTrue(updateReceived.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

			Context observedStatusCtx = statusCtx.get();
			assertNotNull(observedStatusCtx);
			assertTrue(observedStatusCtx.isEventLoopContext());
			assertFalse(((ContextInternal) observedStatusCtx).isDuplicate(),
					"subscription listener must run on a root context, not a DuplicatedContext");
			assertNotSame(duplicatedStartCtx, observedStatusCtx);
			assertSame(observedStatusCtx, updateCtx.get());
			assertSame(callerCtx.context(), subscribeCallerCtx.get());

			CompletableFuture<Void> cancelResult = new CompletableFuture<>();
			AtomicReference<Context> cancelCallerCtx = new AtomicReference<>();
			callerCtx.run(() -> subscription.cancel().whenComplete((r, err) -> {
				cancelCallerCtx.set(Vertx.currentContext());
				if (err != null) {
					cancelResult.completeExceptionally(err);
				} else {
					cancelResult.complete(null);
				}
			}));
			cancelResult.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertSame(callerCtx.context(), cancelCallerCtx.get());

			CompletableFuture<Void> stopResult = new CompletableFuture<>();
			AtomicReference<Context> stopCallerCtx = new AtomicReference<>();
			callerCtx.run(() -> node.stop().whenComplete((r, err) -> {
				stopCallerCtx.set(Vertx.currentContext());
				if (err != null) {
					stopResult.completeExceptionally(err);
				} else {
					stopResult.complete(null);
				}
			}));
			stopResult.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertSame(callerCtx.context(), stopCallerCtx.get());
			assertTrue(streamDeleted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
		} finally {
			if (node.isRunning()) {
				node.stop().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
			}
			server.close().toCompletionStage().toCompletableFuture().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		}
	}

	private static SubscriptionListener<Value> noopListener() {
		return new SubscriptionListener<>() {
			@Override
			public void onUpdate(Value record) {
			}

			@Override
			public void onStatusChange(int subscribedNodes) {
			}
		};
	}

	private static String sseEvent(String id, String name, JsonObject data) {
		return "id: " + id + "\nevent: " + name + "\ndata: " + data.encode() + "\n\n";
	}

	private static HttpResponse<Buffer> acceptedResponse(JsonObject body) {
		JsonArray targets = body.getJsonArray("targets", new JsonArray());
		JsonArray results = new JsonArray();
		for (int i = 0; i < targets.size(); i++) {
			results.add(new JsonObject().put("accepted", true));
		}
		return statusResponse(200, new JsonObject().put("targets", results));
	}

	@SuppressWarnings("unchecked")
	private static HttpResponse<Buffer> statusResponse(int statusCode, JsonObject jsonBody) {
		return (HttpResponse<Buffer>) Proxy.newProxyInstance(
				HttpResponse.class.getClassLoader(),
				new Class<?>[] { HttpResponse.class },
				(proxy, method, args) -> switch (method.getName()) {
					case "statusCode" -> statusCode;
					case "statusMessage" -> "STATUS_" + statusCode;
					case "bodyAsJsonObject" -> jsonBody;
					case "bodyAsString" -> jsonBody != null ? jsonBody.encode() : "";
					default -> throw new UnsupportedOperationException("Unexpected HttpResponse call: " + method.getName());
				});
	}

	private static final class FakeStream {
		private final int statusCode;
		private final String retryAfter;
		private final AtomicBoolean reset = new AtomicBoolean();
		private final CountDownLatch resumed = new CountDownLatch(1);
		private volatile Handler<Buffer> dataHandler;
		private volatile Handler<Void> endHandler;
		private volatile Handler<Throwable> exceptionHandler;
		private final HttpClientRequest request;
		private final HttpClientResponse response;

		FakeStream(int statusCode, String retryAfter) {
			this.statusCode = statusCode;
			this.retryAfter = retryAfter;
			this.request = (HttpClientRequest) Proxy.newProxyInstance(
					HttpClientRequest.class.getClassLoader(),
					new Class<?>[] { HttpClientRequest.class },
					(proxy, method, args) -> {
						if ("reset".equals(method.getName())) {
							reset.set(true);
							return Future.succeededFuture(Boolean.TRUE);
						}
						throw new UnsupportedOperationException("Unexpected HttpClientRequest call: " + method.getName());
					});
			this.response = (HttpClientResponse) Proxy.newProxyInstance(
					HttpClientResponse.class.getClassLoader(),
					new Class<?>[] { HttpClientResponse.class },
					(proxy, method, args) -> switch (method.getName()) {
						case "statusCode" -> this.statusCode;
						case "getHeader" -> "Retry-After".equalsIgnoreCase(String.valueOf(args[0])) ? this.retryAfter : null;
						case "body" -> Future.succeededFuture(Buffer.buffer());
						case "handler" -> {
							@SuppressWarnings("unchecked")
							Handler<Buffer> h = (Handler<Buffer>) args[0];
							this.dataHandler = h;
							yield proxy;
						}
						case "endHandler" -> {
							@SuppressWarnings("unchecked")
							Handler<Void> h = (Handler<Void>) args[0];
							this.endHandler = h;
							yield proxy;
						}
						case "exceptionHandler" -> {
							@SuppressWarnings("unchecked")
							Handler<Throwable> h = (Handler<Throwable>) args[0];
							this.exceptionHandler = h;
							yield proxy;
						}
						case "resume" -> {
							resumed.countDown();
							yield proxy;
						}
						case "request" -> this.request;
						case "equals" -> proxy == args[0];
						case "hashCode" -> System.identityHashCode(proxy);
						case "toString" -> "FakeStream(" + this.statusCode + ")";
						default -> throw new UnsupportedOperationException("Unexpected HttpClientResponse call: " + method.getName());
					});
		}

		HttpClientResponse response() {
			return response;
		}

		boolean awaitResumed(long timeout, TimeUnit unit) throws InterruptedException {
			return resumed.await(timeout, unit);
		}

		boolean wasReset() {
			return reset.get();
		}

		void emitChunk(String text) {
			Handler<Buffer> h = dataHandler;
			assertNotNull(h, "dataHandler must be installed");
			h.handle(Buffer.buffer(text, "UTF-8"));
		}

		void emitEnd() {
			Handler<Void> h = endHandler;
			assertNotNull(h, "endHandler must be installed");
			h.handle(null);
		}
	}
}
