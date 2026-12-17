package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.DeleteFull;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.FetchHits;
import io.zulia.client.command.builder.Highlight;
import io.zulia.client.command.builder.ScoredQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.command.builder.Sort;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.result.CompleteResult;
import io.zulia.client.result.FetchHitsResult;
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.FetchType;
import io.zulia.message.ZuliaQuery.ScoredResult;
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
import java.util.Set;

/**
 * Finding the ids first and loading the documents after gives the same results as a search that returns the documents.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class SearchThenFetchTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(3);

	private static final String INDEX_A = "searchThenFetchA";
	private static final String INDEX_B = "searchThenFetchB";
	private static final String ALIAS = "searchThenFetchRead";
	private static final int DOCS_PER_INDEX = 150;
	private static final int DOCS = DOCS_PER_INDEX * 2;
	private static final int PAGE = 70;
	private static final int BATCH = 40;

	@Test
	@Order(1)
	public void createIndexes() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		for (String indexName : List.of(INDEX_A, INDEX_B)) {
			ClientIndexConfig indexConfig = new ClientIndexConfig();
			indexConfig.addDefaultSearchField("title");
			indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
			indexConfig.addFieldConfig(FieldConfigBuilder.createInt("year").index().sort());
			indexConfig.setIndexName(indexName);
			indexConfig.setNumberOfShards(4);
			zuliaWorkPool.createIndex(indexConfig);

			for (int i = 0; i < DOCS_PER_INDEX; i++) {
				// the same ids are in both indexes
				Document document = new Document("title", "special " + "filler ".repeat(i % 7)).append("year", 2000 + i % 5).append("source", indexName);
				zuliaWorkPool.store(new Store("doc" + i, indexName, ResultDocBuilder.from(document)));
			}
		}
		zuliaWorkPool.createIndexAlias(ALIAS, List.of(INDEX_A, INDEX_B));
	}

	@Test
	@Order(2)
	public void matchesSearchWithDocuments() throws Exception {
		for (Search search : List.of(byScore(), byYear())) {
			List<CompleteResult> expected = new ArrayList<>();
			nodeExtension.getClient().searchAllAsCompleteResult(search, expected::add);
			Assertions.assertEquals(DOCS, expected.size());

			// twice, because the search has to be usable again afterwards
			for (int run = 0; run < 2; run++) {
				List<CompleteResult> results = new ArrayList<>();
				FetchHitsResult fetchHitsResult = nodeExtension.getClient().searchAllThenFetch(search, BATCH, results::add);

				Assertions.assertEquals(new FetchHitsResult(List.of(), List.of(), false), fetchHitsResult);
				Assertions.assertEquals(DOCS, results.size());
				for (int i = 0; i < DOCS; i++) {
					CompleteResult result = results.get(i);
					Assertions.assertEquals(expected.get(i).getUniqueId(), result.getUniqueId(), "result " + i);
					Assertions.assertEquals(expected.get(i).getIndexName(), result.getIndexName(), "result " + i);
					Assertions.assertEquals(expected.get(i).getScore(), result.getScore(), "result " + i);
					Assertions.assertEquals(expected.get(i).getSortValues(), result.getSortValues(), "result " + i);
					Assertions.assertEquals(expected.get(i).getDocument(), result.getDocument(), "result " + i);
					Assertions.assertEquals(result.getIndexName(), result.getDocument().getString("source"), "the document comes from the index of the hit");
				}
				Assertions.assertEquals(FetchType.FULL, search.getResultFetchType());
			}
		}
	}

	@Test
	@Order(3)
	public void usesDocumentFieldsOfTheSearch() throws Exception {
		assertDocumentsHaveOnly(Set.of("year"), byYear().addDocumentField("year"));
		assertDocumentsHaveOnly(Set.of("year", "source"), byYear().addDocumentMaskedField("title"));
	}

	private static void assertDocumentsHaveOnly(Set<String> fields, Search search) throws Exception {
		List<CompleteResult> results = new ArrayList<>();
		Assertions.assertTrue(nodeExtension.getClient().searchAllThenFetch(search, results::add).missing().isEmpty());
		Assertions.assertEquals(DOCS, results.size());
		for (CompleteResult result : results) {
			Assertions.assertEquals(fields, result.getDocument().keySet());
		}
	}

	@Test
	@Order(4)
	public void stopsWhenTheHandlerReturnsFalse() throws Exception {
		List<String> handled = new ArrayList<>();
		FetchHitsResult fetchHitsResult = nodeExtension.getClient().searchAllThenFetch(byYear(), BATCH, result -> {
			handled.add(result.getUniqueId());
			return handled.size() < BATCH + 5;
		});
		Assertions.assertEquals(BATCH + 5, handled.size());
		Assertions.assertTrue(fetchHitsResult.stopped());
	}

	@Test
	@Order(5)
	public void rejectsUnsupportedSearches() {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		Assertions.assertThrows(IllegalArgumentException.class,
				() -> zuliaWorkPool.searchAllThenFetch(byScore().addHighlight(new Highlight("title")), _ -> true));
		Assertions.assertThrows(IllegalArgumentException.class,
				() -> zuliaWorkPool.searchAllThenFetch(byScore().setResultFetchType(FetchType.NONE), _ -> true));
	}

	@Test
	@Order(6)
	public void startSkipsHitsOnlyOnce() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		List<String> all = new ArrayList<>();
		zuliaWorkPool.searchAllAsScoredResult(byYear(), hit -> all.add(key(hit)));
		List<String> expected = all.subList(10, DOCS);

		Search search = byYear().setStart(10);
		List<String> searched = new ArrayList<>();
		zuliaWorkPool.searchAllAsScoredResult(search, hit -> searched.add(key(hit)));
		Assertions.assertEquals(expected, searched);
		Assertions.assertEquals(10, search.getStart());

		List<String> fetched = new ArrayList<>();
		zuliaWorkPool.searchAllThenFetch(search, BATCH, result -> fetched.add(key(result)));
		Assertions.assertEquals(expected, fetched);
		Assertions.assertEquals(10, search.getStart());
	}

	@Test
	@Order(7)
	public void fetchUsesThePrimaryReplicaSettings() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		List<ScoredResult> hits = zuliaWorkPool.search(byYear()).getResults();

		// the indexes have no replicas, so a fetch that asks for one has to fail
		Exception exception = Assertions.assertThrows(Exception.class,
				() -> zuliaWorkPool.fetchHits(new FetchHits(hits).setPrimaryReplicaSettings(PrimaryReplicaSettings.REPLICA_ONLY), _ -> true));
		Assertions.assertTrue(exception.getMessage().contains("is offline for <REPLICA_ONLY>"), exception.getMessage());

		List<CompleteResult> results = new ArrayList<>();
		zuliaWorkPool.fetchHits(new FetchHits(hits).setPrimaryReplicaSettings(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE), results::add);
		Assertions.assertEquals(hits.size(), results.size());
	}

	@Test
	@Order(8)
	public void recordWithOnlyMetadataIsNotMissing() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		zuliaWorkPool.store(new Store("metadataOnly", INDEX_A, ResultDocBuilder.newBuilder().setMetadata(new Document("owner", "library"))));

		for (FetchType fetchType : List.of(FetchType.FULL, FetchType.META, FetchType.ALL)) {
			List<CompleteResult> results = new ArrayList<>();
			Search search = new Search(INDEX_A).addQuery(new ScoredQuery("zuliaId:metadataOnly")).setAmount(PAGE).setRealtime(true)
					.setResultFetchType(fetchType);
			Assertions.assertTrue(zuliaWorkPool.searchAllThenFetch(search, results::add).missing().isEmpty());
			Assertions.assertEquals(1, results.size());
			Assertions.assertTrue(results.getFirst().getDocument().isEmpty());
			Assertions.assertEquals(FetchType.FULL.equals(fetchType) ? null : "library", results.getFirst().getMetadata().getString("owner"));
		}
	}

	@Test
	@Order(9)
	public void deletedDocumentsAreReportedAsMissing() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		List<ScoredResult> hits = new ArrayList<>();
		zuliaWorkPool.searchAllAsScoredResult(byYear().setResultFetchType(FetchType.NONE), hits::add);

		List<ScoredResult> deleted = List.of(hits.getFirst(), hits.get(BATCH + 10), hits.getLast());
		for (ScoredResult hit : deleted) {
			zuliaWorkPool.delete(new DeleteFull(hit.getUniqueId(), hit.getIndexName()));
		}

		List<CompleteResult> results = new ArrayList<>();
		FetchHitsResult fetchHitsResult = zuliaWorkPool.fetchHits(new FetchHits(hits).setBatchSize(BATCH).setRealtime(true), results::add);

		Assertions.assertEquals(new FetchHitsResult(deleted, List.of(), false), fetchHitsResult);
		Assertions.assertEquals(deleted,
				zuliaWorkPool.fetchHits(new FetchHits(hits).setResultFetchType(FetchType.META).setRealtime(true), _ -> true).missing());
		hits.removeAll(deleted);
		Assertions.assertEquals(hits.stream().map(SearchThenFetchTest::key).toList(), results.stream().map(SearchThenFetchTest::key).toList());
	}

	@Test
	@Order(10)
	public void updatedDocumentsAreReportedAsChanged() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		List<ScoredResult> hits = zuliaWorkPool.search(byYear()).getResults();

		ScoredResult updated = hits.get(3);
		Document document = new Document("title", "ordinary").append("year", 1990);
		zuliaWorkPool.store(new Store(updated.getUniqueId(), updated.getIndexName(), ResultDocBuilder.from(document)));

		List<CompleteResult> results = new ArrayList<>();
		FetchHitsResult fetchHitsResult = zuliaWorkPool.fetchHits(new FetchHits(hits).setRealtime(true), results::add);

		Assertions.assertEquals(new FetchHitsResult(List.of(), List.of(updated), false), fetchHitsResult);
		Assertions.assertEquals("ordinary", results.get(3).getDocument().getString("title"));
		Assertions.assertTrue(results.get(3).getTimestamp() > updated.getTimestamp());
	}

	private static String key(ScoredResult hit) {
		return hit.getIndexName() + ":" + hit.getUniqueId();
	}

	private static String key(CompleteResult result) {
		return result.getIndexName() + ":" + result.getUniqueId();
	}

	private static Search byScore() {
		return new Search(ALIAS).addQuery(new ScoredQuery("title:special")).setAmount(PAGE).setRealtime(true);
	}

	private static Search byYear() {
		return byScore().addSort(new Sort("year").descending()).addSort(new Sort("zuliaId"));
	}
}
