package io.zulia.client.pool;

import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.zulia.client.command.BatchFetch;
import io.zulia.client.command.builder.FetchHits;
import io.zulia.client.config.ZuliaPoolConfig;
import io.zulia.client.result.BatchFetchResult;
import io.zulia.client.result.FetchHitsResult;
import io.zulia.client.result.FetchResult;
import io.zulia.message.ZuliaBase.Node;
import io.zulia.message.ZuliaBase.ResultDocument;
import io.zulia.message.ZuliaQuery.ScoredResult;
import io.zulia.message.ZuliaServiceGrpc.ZuliaServiceImplBase;
import io.zulia.message.ZuliaServiceOuterClass.BatchFetchRequest;
import io.zulia.message.ZuliaServiceOuterClass.FetchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A batch fetch is a streaming call, so its failures have to be raised while the pool can still retry them.
 */
class BatchFetchRetryTest {

	private static final String INDEX = "myIndex";

	private final AtomicInteger calls = new AtomicInteger();
	private int failures;
	private int failuresAfterFirstResponse;
	private Server server;
	private ZuliaWorkPool pool;

	@BeforeEach
	void setUp() throws Exception {
		server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create()).addService(new ZuliaServiceImplBase() {
			@Override
			public void batchFetch(BatchFetchRequest request, StreamObserver<FetchResponse> responseObserver) {
				if (calls.incrementAndGet() <= failures) {
					responseObserver.onError(Status.UNAVAILABLE.asRuntimeException());
					return;
				}
				for (String uniqueId : request.getBatchFetchGroup(0).getUniqueIdList()) {
					ResultDocument resultDocument = ResultDocument.newBuilder().setIndexName(INDEX).setUniqueId(uniqueId).setTimestamp(1).build();
					responseObserver.onNext(FetchResponse.newBuilder().setResultDocument(resultDocument).build());
					if (calls.get() <= failuresAfterFirstResponse) {
						responseObserver.onError(Status.UNAVAILABLE.asRuntimeException());
						return;
					}
				}
				responseObserver.onCompleted();
			}
		}).build().start();

		ZuliaPoolConfig config = new ZuliaPoolConfig();
		config.setNodeUpdateEnabled(false);
		config.setRoutingEnabled(false);
		config.setConnectionListener(null);
		config.setDefaultRetries(2);
		config.addNode(Node.newBuilder().setServerAddress("localhost").setServicePort(server.getPort()).build());
		pool = new ZuliaWorkPool(config);
	}

	@AfterEach
	void tearDown() {
		pool.close();
		server.shutdownNow();
	}

	@Test
	void failureIsRetriedAndNoResultIsLost() throws Exception {
		failures = 1;
		var results = pool.batchFetch(fetch("a", "b", "c")).getFetchResults();
		assertEquals(List.of("a", "b", "c"), results.stream().map(FetchResult::getUniqueId).toList());
		assertEquals(2, calls.get());
	}

	@Test
	void failureIsRaisedByTheCallOnceRetriesRunOut() {
		failures = Integer.MAX_VALUE;
		assertThrows(StatusRuntimeException.class, () -> pool.batchFetch(fetch("a")));
		assertEquals(3, calls.get());
	}

	@Test
	void noResultsIsNotAFailure() throws Exception {
		assertTrue(pool.batchFetch(fetch()).getFetchResults().isEmpty());
		assertEquals(1, calls.get());
	}

	@Test
	void fetchHitsRetriesABatchThatFailsPartway() throws Exception {
		failuresAfterFirstResponse = 1;
		List<ScoredResult> hits = Stream.of("a", "b", "c").map(id -> ScoredResult.newBuilder().setIndexName(INDEX).setUniqueId(id).build()).toList();

		List<String> handled = new ArrayList<>();
		FetchHitsResult fetchHitsResult = pool.fetchHits(new FetchHits(hits), result -> handled.add(result.getUniqueId()));

		assertEquals(List.of("a", "b", "c"), handled);
		assertTrue(fetchHitsResult.missing().isEmpty());
		assertEquals(2, calls.get());
	}

	@Test
	void streamedResultsRaiseAPartwayFailureToTheReader() throws Exception {
		failuresAfterFirstResponse = 1;
		BatchFetchResult result = pool.batchFetch(fetch("a", "b", "c"));
		assertThrows(StatusRuntimeException.class, result::getFetchResults);
		assertEquals(1, calls.get());
	}

	private static BatchFetch fetch(String... uniqueIds) {
		return new BatchFetch().addFetchDocumentsFromUniqueIds(List.of(uniqueIds), INDEX);
	}
}
