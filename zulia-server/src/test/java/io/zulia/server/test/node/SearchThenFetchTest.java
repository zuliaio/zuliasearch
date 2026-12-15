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
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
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
			search.clearLastResult();

			// twice, because the search has to be usable again afterwards
			for (int run = 0; run < 2; run++) {
				List<CompleteResult> results = new ArrayList<>();
				List<ScoredResult> missing = nodeExtension.getClient().searchAllThenFetch(search, BATCH, results::add);

				Assertions.assertTrue(missing.isEmpty());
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
		nodeExtension.getClient().searchAllThenFetch(byYear().addDocumentField("year"), result -> {
			Assertions.assertEquals(Set.of("year"), result.getDocument().keySet());
			return true;
		});
		nodeExtension.getClient().searchAllThenFetch(byYear().addDocumentMaskedField("title"), result -> {
			Assertions.assertEquals(Set.of("year", "source"), result.getDocument().keySet());
			return true;
		});
	}

	@Test
	@Order(4)
	public void stopsWhenTheHandlerReturnsFalse() throws Exception {
		List<String> handled = new ArrayList<>();
		nodeExtension.getClient().searchAllThenFetch(byYear(), BATCH, result -> {
			handled.add(result.getUniqueId());
			return handled.size() < BATCH + 5;
		});
		Assertions.assertEquals(BATCH + 5, handled.size());
	}

	@Test
	@Order(5)
	public void rejectsSearchesThatNeedTheDocument() {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		Assertions.assertThrows(IllegalArgumentException.class,
				() -> zuliaWorkPool.searchAllThenFetch(byScore().addHighlight(new Highlight("title")), _ -> true));
		Assertions.assertThrows(IllegalArgumentException.class,
				() -> zuliaWorkPool.searchAllThenFetch(byScore().setResultFetchType(FetchType.META), _ -> true));
	}

	@Test
	@Order(6)
	public void deletedDocumentsAreReportedAsMissing() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		List<ScoredResult> hits = new ArrayList<>();
		zuliaWorkPool.searchAllAsScoredResult(byYear().setResultFetchType(FetchType.NONE), hits::add);

		// the first, one in the middle of a batch and the last
		List<ScoredResult> deleted = List.of(hits.getFirst(), hits.get(BATCH + 10), hits.getLast());
		for (ScoredResult hit : deleted) {
			zuliaWorkPool.delete(new DeleteFull(hit.getUniqueId(), hit.getIndexName()));
		}

		List<CompleteResult> results = new ArrayList<>();
		List<ScoredResult> missing = zuliaWorkPool.fetchHits(new FetchHits(hits).setBatchSize(BATCH).setRealtime(true), results::add);

		Assertions.assertEquals(deleted, missing);
		hits.removeAll(deleted);
		Assertions.assertEquals(hits.stream().map(SearchThenFetchTest::key).toList(),
				results.stream().map(result -> result.getIndexName() + ":" + result.getUniqueId()).toList());
	}

	private static String key(ScoredResult hit) {
		return hit.getIndexName() + ":" + hit.getUniqueId();
	}

	private static Search byScore() {
		return new Search(ALIAS).addQuery(new ScoredQuery("title:special")).setAmount(PAGE).setRealtime(true);
	}

	private static Search byYear() {
		return byScore().addSort(new Sort("year").descending()).addSort(new Sort("zuliaId"));
	}
}
