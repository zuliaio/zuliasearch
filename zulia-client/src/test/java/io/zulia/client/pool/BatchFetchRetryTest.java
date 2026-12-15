package io.zulia.client.pool;

import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.zulia.client.command.BatchFetch;
import io.zulia.client.config.ZuliaPoolConfig;
import io.zulia.client.result.FetchResult;
import io.zulia.message.ZuliaBase.Node;
import io.zulia.message.ZuliaBase.ResultDocument;
import io.zulia.message.ZuliaServiceGrpc.ZuliaServiceImplBase;
import io.zulia.message.ZuliaServiceOuterClass.BatchFetchRequest;
import io.zulia.message.ZuliaServiceOuterClass.FetchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A batch fetch is a streaming call, so its failures have to be raised while the pool can still retry them.
 */
class BatchFetchRetryTest {

	private final AtomicInteger calls = new AtomicInteger();
	private int failures;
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
					responseObserver.onNext(FetchResponse.newBuilder().setResultDocument(ResultDocument.newBuilder().setUniqueId(uniqueId)).build());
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

	private static BatchFetch fetch(String... uniqueIds) {
		return new BatchFetch().addFetchDocumentsFromUniqueIds(List.of(uniqueIds), "myIndex");
	}
}
