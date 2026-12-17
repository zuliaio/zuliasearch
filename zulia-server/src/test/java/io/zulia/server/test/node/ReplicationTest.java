package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.BatchFetch;
import io.zulia.client.command.Fetch;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.BatchFetchGroupBuilder;
import io.zulia.client.command.builder.ScoredQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.result.FetchHitsResult;
import io.zulia.client.result.FetchResult;
import io.zulia.client.result.SearchResult;
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.FetchType;
import io.zulia.server.test.node.shared.RestNodeExtension;
import io.zulia.server.test.node.shared.TestHelper;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class ReplicationTest {

	@RegisterExtension
	static final RestNodeExtension nodeExtension = new RestNodeExtension(2);

	private static final String INDEX = "replicationTest";
	private static final int DOC_COUNT = 50;
	private static final int EXTRA_DOC_COUNT = 25;

	private static final long REPLICATION_WAIT_MS = 30_000;
	private static final long REPLICATION_POLL_INTERVAL_MS = 200;

	@Test
	@Order(1)
	public void createIndexWithReplica() throws Exception {
		ZuliaWorkPool client = nodeExtension.getGrpcClient();

		ClientIndexConfig config = new ClientIndexConfig();
		config.addDefaultSearchField("title");
		config.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		config.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD).sort());
		config.addFieldConfig(FieldConfigBuilder.createInt("seq").index().sort());
		config.setIndexName(INDEX);
		config.setNumberOfShards(1);
		config.setNumberOfReplicas(1);
		config.setShardCommitInterval(10); // commit every 10 docs to trigger replication

		client.createIndex(config);
	}

	@Test
	@Order(2)
	public void indexDocumentsAndReplicate() throws Exception {
		ZuliaWorkPool client = nodeExtension.getGrpcClient();

		for (int i = 0; i < DOC_COUNT; i++) {
			Document doc = new Document();
			doc.put("id", String.valueOf(i));
			doc.put("title", "doc " + i);
			doc.put("seq", i);
			Store store = new Store(String.valueOf(i), INDEX);
			store.setResultDocument(ResultDocBuilder.newBuilder().setDocument(doc));
			client.store(store);
		}

		// Optimize forces a final commit so the replica converges to a deterministic last generation
		// regardless of where the doc counter landed relative to shardCommitInterval.
		client.optimizeIndex(INDEX);

		long primaryHits = countHits(PrimaryReplicaSettings.PRIMARY_ONLY);
		Assertions.assertEquals(DOC_COUNT, primaryHits, "primary should have all docs after optimize");

		long replicaHits = waitForReplicaCount(DOC_COUNT);
		Assertions.assertEquals(DOC_COUNT, replicaHits, "replica did not converge to primary count within " + REPLICATION_WAIT_MS + "ms");
	}

	@Test
	@Order(3)
	public void primaryIfAvailableReturnsCorrectCount() throws Exception {
		long hits = countHits(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE);
		Assertions.assertEquals(DOC_COUNT, hits);
	}

	@Test
	@Order(4)
	public void additionalWritesContinueReplicating() throws Exception {
		ZuliaWorkPool client = nodeExtension.getGrpcClient();

		for (int i = DOC_COUNT; i < DOC_COUNT + EXTRA_DOC_COUNT; i++) {
			Document doc = new Document();
			doc.put("id", String.valueOf(i));
			doc.put("title", "extra " + i);
			doc.put("seq", i);
			Store store = new Store(String.valueOf(i), INDEX);
			store.setResultDocument(ResultDocBuilder.newBuilder().setDocument(doc));
			client.store(store);
		}

		client.optimizeIndex(INDEX);

		int expected = DOC_COUNT + EXTRA_DOC_COUNT;
		long replicaHits = waitForReplicaCount(expected);
		Assertions.assertEquals(expected, replicaHits, "replica did not catch up after additional writes");
	}

	@Test
	@Order(5)
	public void fetchFromReplicaServesDocument() throws Exception {
		Search search = new Search(INDEX).setPrimaryReplicaSettings(PrimaryReplicaSettings.REPLICA_ONLY);
		search.addQuery(new ScoredQuery("seq:42"));
		SearchResult result = nodeExtension.getGrpcClient().search(search);
		Assertions.assertEquals(1, result.getTotalHits(), "replica should serve a doc indexed earlier in the suite");
	}

	@Test
	@Order(6)
	public void fetchByIdFromReplicaServesDocument() throws Exception {
		// fetch execution used to consult only the primary shard map, so a fetch routed to the replica node
		// failed with ShardDoesNotExistException for a shard the node actually hosts
		Fetch fetch = new Fetch("42", INDEX).setResultFetchType(FetchType.FULL).setPrimaryReplicaSettings(PrimaryReplicaSettings.REPLICA_ONLY);
		FetchResult result = nodeExtension.getGrpcClient().fetch(fetch);
		Assertions.assertTrue(result.hasResultDocument(), "replica must serve the fetched document");
		Assertions.assertEquals(42, result.getDocument().getInteger("seq"), "replica fetch must return the right document");

		// the fallback mode must work from either role too
		Fetch fallback = new Fetch("42", INDEX).setResultFetchType(FetchType.FULL).setPrimaryReplicaSettings(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE);
		Assertions.assertTrue(nodeExtension.getGrpcClient().fetch(fallback).hasResultDocument(), "primary-if-available fetch must return the document");
	}

	@Test
	@Order(7)
	public void replicationStateEndpointReportsProgress() throws Exception {
		// Both nodes return the full shard mapping, but only the primary has lastAttemptedGeneration set.
		// Find the node that actually owns the primary by matching that field in the body.
		String primaryBody = fetchReplicationStateFromPrimary();
		Assertions.assertNotNull(primaryBody, "no REST node reported populated primary state");
		Assertions.assertTrue(primaryBody.contains("\"shardNumber\":0"), "expected shard 0 in response: " + primaryBody);
		Assertions.assertTrue(primaryBody.contains("lastAttemptedGeneration"), "expected lastAttemptedGeneration in response: " + primaryBody);
		Assertions.assertTrue(primaryBody.contains("\"replicas\""), "expected replicas array: " + primaryBody);
	}

	@Test
	@Order(8)
	public void searchAllThenFetchReadsFromReplica() throws Exception {
		Search search = new Search(INDEX).setAmount(20).setPrimaryReplicaSettings(PrimaryReplicaSettings.REPLICA_ONLY);
		AtomicInteger found = new AtomicInteger();
		FetchHitsResult fetchHitsResult = nodeExtension.getGrpcClient().searchAllThenFetch(search, 10, result -> {
			Assertions.assertEquals(result.getUniqueId(), result.getDocument().getString("id"));
			found.incrementAndGet();
			return true;
		});
		Assertions.assertTrue(fetchHitsResult.missing().isEmpty());
		Assertions.assertEquals(DOC_COUNT + EXTRA_DOC_COUNT, found.get());
	}

	@Test
	@Order(9)
	public void batchFetchGroupReadsFromReplica() throws Exception {
		BatchFetchGroupBuilder group = new BatchFetchGroupBuilder(INDEX, List.of("1", "42")).setPrimaryReplicaSettings(PrimaryReplicaSettings.REPLICA_ONLY);
		List<FetchResult> results = nodeExtension.getGrpcClient().batchFetch(new BatchFetch().addFetchGroup(group)).getFetchResults();
		Assertions.assertEquals(List.of(1, 42), results.stream().map(result -> result.getDocument().getInteger("seq")).toList());
	}

	private long countHits(PrimaryReplicaSettings setting) throws Exception {
		Search search = new Search(INDEX).setPrimaryReplicaSettings(setting);
		search.setAmount(0);
		return nodeExtension.getGrpcClient().search(search).getTotalHits();
	}

	private long waitForReplicaCount(long expected) throws Exception {
		long deadline = System.currentTimeMillis() + REPLICATION_WAIT_MS;
		long replicaHits = -1;
		while (System.currentTimeMillis() < deadline) {
			replicaHits = countHits(PrimaryReplicaSettings.REPLICA_ONLY);
			if (replicaHits == expected) {
				return replicaHits;
			}
			Thread.sleep(REPLICATION_POLL_INTERVAL_MS);
		}
		return replicaHits;
	}

	private String fetchReplicationStateFromPrimary() throws Exception {
		HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
		int[] restPorts = { TestHelper.restPort(0), TestHelper.restPort(1) };
		String fallback = null;
		for (int port : restPorts) {
			HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/replication/" + INDEX)).timeout(Duration.ofSeconds(5)).GET()
					.build();
			HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
			if (resp.statusCode() != 200 || resp.body().isBlank()) {
				continue;
			}
			if (resp.body().contains("lastAttemptedGeneration")) {
				return resp.body();
			}
			fallback = resp.body();
		}
		return fallback;
	}
}
