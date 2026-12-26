package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.CountFacet;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.result.SearchResult;
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.server.test.node.shared.NodeExtension;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A replica gets the index and the taxonomy as two sets of files. Its facet counts must be right while the primary commits, merges and
 * deletes old taxonomy files, and must end up the same as on the primary.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class ReplicatedFacetTest {

	// Far fewer than the values of each facet, so the writer looks most of them up in the taxonomy
	private static final int MAX_FACETS_CACHED_PER_DIMENSION = 8;

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(2, config -> config.setMaxFacetsCachedPerDimension(MAX_FACETS_CACHED_PER_DIMENSION));

	private static final String INDEX = "replicatedFacetTest";
	private static final int DOCUMENTS = 4_000;
	private static final int WRITERS = 4;
	private static final int VENUES = 40;
	private static final int AUTHORS = 3_000;
	private static final int PARENTS = 25;
	private static final int CHILDREN = 1_000;
	// A copy that failed is only tried again every 30 seconds once no more commits come
	private static final long REPLICATION_WAIT_MS = 120_000;

	/**
	 * The seed that each document was last stored with. All facet values follow from it.
	 */
	private static final Map<Integer, Integer> SEEDS = new TreeMap<>();

	private record Counts(long hits, Map<String, Long> venues, Map<String, Long> authors, Map<String, Long> paths) {

		private static Counts empty() {
			return new Counts(0, new TreeMap<>(), new TreeMap<>(), new TreeMap<>());
		}
	}

	@Test
	@Order(1)
	public void createIndex() throws Exception {
		ClientIndexConfig config = new ClientIndexConfig();
		config.addDefaultSearchField("id");
		config.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD));
		config.addFieldConfig(FieldConfigBuilder.createString("venue").facet());
		config.addFieldConfig(FieldConfigBuilder.createString("authors").facet());
		config.addFieldConfig(FieldConfigBuilder.createString("path").facetHierarchical());
		config.setIndexName(INDEX);
		// Each node has a primary and a replica
		config.setNumberOfShards(2);
		config.setNumberOfReplicas(1);
		config.setShardCommitInterval(100);
		nodeExtension.getClient().createIndex(config);

		// The replica starts with an empty taxonomy of its own, which the files of the primary have to replace
		Assertions.assertEquals(Counts.empty(), counts(PrimaryReplicaSettings.REPLICA_ONLY));
	}

	@Test
	@Order(2)
	public void replicaCountsAreRightWhileDocumentsArrive() throws Exception {
		storeWhileReadingReplica(0);
		assertPrimaryAndReplica();
	}

	@Test
	@Order(3)
	public void replicaCountsFollowChangedDocuments() throws Exception {
		// Half of the values were used before and half are new
		storeWhileReadingReplica(DOCUMENTS / 2);
		assertPrimaryAndReplica();
	}

	@Test
	@Order(4)
	public void replicaCountsSurviveRestart() throws Exception {
		nodeExtension.restartNodes();
		assertPrimaryAndReplica();
		storeWhileReadingReplica(DOCUMENTS);
		assertPrimaryAndReplica();
	}

	private static void storeWhileReadingReplica(int seedOffset) throws Exception {
		AtomicInteger next = new AtomicInteger();
		AtomicBoolean stored = new AtomicBoolean();
		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			Future<?> reader = executor.submit(() -> {
				while (!stored.get()) {
					assertEveryHitIsCounted();
				}
				return null;
			});
			try {
				List<Future<?>> writers = new ArrayList<>();
				for (int i = 0; i < WRITERS; i++) {
					writers.add(executor.submit(() -> {
						for (int id = next.getAndIncrement(); id < DOCUMENTS; id = next.getAndIncrement()) {
							store(id, id + seedOffset);
						}
						return null;
					}));
				}
				for (Future<?> writer : writers) {
					writer.get();
				}
			}
			finally {
				stored.set(true);
			}
			reader.get();
		}
		for (int id = 0; id < DOCUMENTS; id++) {
			SEEDS.put(id, id + seedOffset);
		}
	}

	private static void store(int id, int seed) throws Exception {
		Document document = new Document("id", String.valueOf(id)).append("venue", venue(seed)).append("authors", authors(seed)).append("path", path(seed));
		nodeExtension.getClient().store(new Store(String.valueOf(id), INDEX).setResultDocument(ResultDocBuilder.newBuilder().setDocument(document)));
	}

	private static String venue(int seed) {
		return "venue" + seed % VENUES;
	}

	private static List<String> authors(int seed) {
		return List.of("author" + seed % AUTHORS, "author" + (seed + 1) % AUTHORS, "author" + (seed + 500) % AUTHORS);
	}

	private static String path(int seed) {
		int child = seed % CHILDREN;
		return "parent" + child % PARENTS + "/child" + child;
	}

	/**
	 * Every document has one venue and one parent, so a hit that a facet does not count has an ordinal the taxonomy of the replica lacks.
	 */
	private static void assertEveryHitIsCounted() throws Exception {
		SearchResult result = search(PrimaryReplicaSettings.REPLICA_ONLY, new CountFacet("venue").setTopN(-1), new CountFacet("path").setTopN(-1));
		for (String facet : List.of("venue", "path")) {
			Map<String, Long> counts = result.getFacetCountsAsMap(facet);
			Assertions.assertEquals(result.getTotalHits(), sum(counts), () -> "replica counts of " + facet + " do not add up to its hits: " + counts);
			String name = facet.equals("venue") ? "venue\\d+" : "parent\\d+";
			Assertions.assertTrue(counts.keySet().stream().allMatch(value -> value.matches(name)), () -> facet + " has values of another facet: " + counts);
		}
	}

	private static void assertPrimaryAndReplica() throws Exception {
		// Forces a last commit, which the replica then has to reach
		nodeExtension.getClient().optimizeIndex(INDEX);
		Counts expected = expected();
		Assertions.assertEquals(expected, counts(PrimaryReplicaSettings.PRIMARY_ONLY), "primary");

		long deadline = System.currentTimeMillis() + REPLICATION_WAIT_MS;
		Counts replica = counts(PrimaryReplicaSettings.REPLICA_ONLY);
		while (!replica.equals(expected) && System.currentTimeMillis() < deadline) {
			Thread.sleep(200);
			replica = counts(PrimaryReplicaSettings.REPLICA_ONLY);
		}
		Assertions.assertEquals(expected, replica, "replica");
	}

	private static Counts expected() {
		Counts counts = new Counts(SEEDS.size(), new TreeMap<>(), new TreeMap<>(), new TreeMap<>());
		for (int seed : SEEDS.values()) {
			counts.venues.merge(venue(seed), 1L, Long::sum);
			authors(seed).forEach(author -> counts.authors.merge(author, 1L, Long::sum));
			counts.paths.merge(path(seed), 1L, Long::sum);
		}
		return counts;
	}

	private static Counts counts(PrimaryReplicaSettings settings) throws Exception {
		List<CountFacet> facets = new ArrayList<>(List.of(new CountFacet("venue"), new CountFacet("authors")));
		for (int parent = 0; parent < PARENTS; parent++) {
			facets.add(new CountFacet("path", "parent" + parent));
		}
		facets.forEach(facet -> facet.setTopN(-1));
		SearchResult result = search(settings, facets.toArray(CountFacet[]::new));

		Map<String, Long> paths = new TreeMap<>();
		for (int i = 0; i < PARENTS; i++) {
			String parent = "parent" + i;
			result.getFacetCountsAsMap("path", parent).forEach((child, count) -> paths.put(parent + "/" + child, count));
		}
		return new Counts(result.getTotalHits(), new TreeMap<>(result.getFacetCountsAsMap("venue")), new TreeMap<>(result.getFacetCountsAsMap("authors")),
				paths);
	}

	private static SearchResult search(PrimaryReplicaSettings settings, CountFacet... facets) throws Exception {
		Search search = new Search(INDEX).setAmount(0).setDontCache(true).setPrimaryReplicaSettings(settings);
		for (CountFacet facet : facets) {
			search.addCountFacet(facet);
		}
		return nodeExtension.getClient().search(search);
	}

	private static long sum(Map<String, Long> counts) {
		return counts.values().stream().mapToLong(Long::longValue).sum();
	}
}
