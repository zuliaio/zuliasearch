package io.zulia.client.pool;

import io.zulia.client.command.BatchFetch;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ZuliaPoolConfig;
import io.zulia.client.result.BatchFetchResult;
import io.zulia.client.result.SearchResult;
import io.zulia.message.ZuliaBase.Node;
import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.LastIndexResult;
import io.zulia.message.ZuliaQuery.LastResult;
import io.zulia.message.ZuliaQuery.ScoredResult;
import io.zulia.message.ZuliaServiceOuterClass.BatchFetchGroup;
import io.zulia.message.ZuliaServiceOuterClass.QueryRequest;
import io.zulia.message.ZuliaServiceOuterClass.QueryResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SearchAllThenFetchTest {

	private static final ScoredResult HIT = ScoredResult.newBuilder().setIndexName("books").setUniqueId("1").build();

	private final List<BatchFetchGroup> groups = new ArrayList<>();
	private int searches;
	private ZuliaWorkPool pool;

	@BeforeEach
	void setUp() {
		ZuliaPoolConfig config = new ZuliaPoolConfig().addNode(Node.newBuilder().setServerAddress("localhost").setServicePort(1).build());
		config.setNodeUpdateEnabled(false);

		pool = new ZuliaWorkPool(config) {
			@Override
			public SearchResult search(Search search) {
				QueryResponse.Builder response = QueryResponse.newBuilder().setLastResult(LastResult.getDefaultInstance());
				if (searches++ == 0) {
					response.addResults(HIT);
				}
				return new SearchResult(response.build());
			}

			@Override
			public BatchFetchResult batchFetch(BatchFetch batchFetch) {
				groups.addAll(batchFetch.getRequest().getBatchFetchGroupList());
				return new BatchFetchResult(Collections.emptyIterator());
			}
		};
	}

	@AfterEach
	void tearDown() {
		pool.close();
	}

	@Test
	void fetchesWithThePrimaryReplicaSettingsOfTheSearch() throws Exception {
		pool.searchAllThenFetch(search().setPrimaryReplicaSettings(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE), _ -> true);

		assertEquals(1, groups.size());
		assertEquals(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE, groups.getFirst().getPrimaryReplicaSettings());
	}

	@Test
	void rejectsABadBatchSizeBeforeSearching() {
		assertThrows(IllegalArgumentException.class, () -> pool.searchAllThenFetch(search(), 0, _ -> true));
		assertEquals(0, searches);
	}

	@Test
	void leavesTheLastResultOfTheSearchAsItWas() throws Exception {
		Search search = search();
		pool.searchAllThenFetch(search, _ -> true);
		assertFalse(search.getRequest().hasLastResult());

		searches = 0;
		LastResult lastResult = LastResult.newBuilder().addLastIndexResult(LastIndexResult.newBuilder().setIndexName("books")).build();
		search.setLastResult(lastResult);
		pool.searchAllThenFetch(search, _ -> true);
		assertEquals(lastResult, search.getRequest().getLastResult());
	}

	@Test
	void searchAllRestoresTheSearchWhenTheHandlerFails() {
		LastResult lastResult = LastResult.newBuilder().addLastIndexResult(LastIndexResult.newBuilder().setIndexName("books")).build();
		for (Search search : List.of(search().setStart(5), search().setStart(5).setLastResult(lastResult))) {
			searches = 0;
			QueryRequest before = search.getRequest();
			assertThrows(IllegalStateException.class, () -> pool.searchAll(search, _ -> {
				throw new IllegalStateException();
			}));
			assertEquals(before, search.getRequest());
		}
	}

	private static Search search() {
		return new Search("books").setAmount(10);
	}
}
