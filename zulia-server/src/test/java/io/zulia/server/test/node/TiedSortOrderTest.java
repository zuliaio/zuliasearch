package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.CountFacet;
import io.zulia.client.command.builder.MatchAllQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.command.builder.Sort;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.result.CompleteResult;
import io.zulia.client.result.SearchResult;
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.server.test.node.shared.NodeExtension;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Hits that tie on every sort value come back in one fixed order, taking turns across shards. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TiedSortOrderTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(3);

	private static final String INDEX_NAME = "tiedSortOrder";
	private static final int SHARDS = 6;
	private static final int DOCS = 300;
	private static final int PAGE = 25;

	@Test
	@Order(1)
	public void createIndex() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("id");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createInt("year").index().sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("type").indexAs(DefaultAnalyzers.LC_KEYWORD).facet());
		indexConfig.setIndexName(INDEX_NAME);
		indexConfig.setNumberOfShards(SHARDS);
		zuliaWorkPool.createIndex(indexConfig);

		for (int i = 0; i < DOCS; i++) {
			Document document = new Document();
			document.put("id", "doc" + i);
			// two long runs of ties
			document.put("year", i < DOCS / 2 ? 2020 : 2021);
			document.put("type", i % 2 == 0 ? "even" : "odd");
			zuliaWorkPool.store(new Store("doc" + i, INDEX_NAME, ResultDocBuilder.from(document)));
		}
	}

	@Test
	@Order(2)
	public void tiedHitsHaveOneOrder() throws Exception {
		List<String> expected = search(DOCS, 0, false).getUniqueIds();
		Assertions.assertEquals(DOCS, expected.size());
		for (int i = 0; i < 10; i++) {
			// a facet changes how node responses are gathered, which used to reorder the ties
			List<String> ids = search(DOCS, 0, i % 2 == 0).getUniqueIds();
			Assertions.assertEquals(expected, ids, "request " + i);
		}
	}

	@Test
	@Order(3)
	public void tiedHitsTakeTurnsAcrossShards() throws Exception {
		List<CompleteResult> results = search(DOCS, 0, false).getCompleteResults();

		Set<Integer> firstShards = new HashSet<>();
		for (CompleteResult result : results.subList(0, SHARDS)) {
			firstShards.add(result.getShard());
			Assertions.assertEquals(0, result.getResultIndex(), "the first hit of each shard comes first");
		}
		Assertions.assertEquals(SHARDS, firstShards.size(), "the first " + SHARDS + " tied hits come one from each shard");

		Map<Integer, Integer> lastIndexForShard = new HashMap<>();
		for (CompleteResult result : results) {
			Integer last = lastIndexForShard.put(result.getShard(), result.getResultIndex());
			if (last != null) {
				Assertions.assertTrue(result.getResultIndex() > last, "each shard keeps its own order");
			}
		}
	}

	@Test
	@Order(4)
	public void startPagesAreSlicesOfOneOrder() throws Exception {
		List<String> expected = search(DOCS, 0, false).getUniqueIds();
		for (int start = 0; start < DOCS; start += PAGE) {
			Assertions.assertEquals(expected.subList(start, start + PAGE), search(PAGE, start, false).getUniqueIds(), "page at start " + start);
		}
	}

	@Test
	@Order(5)
	public void lastResultPagingVisitsEveryHitOnce() throws Exception {
		List<String> ids = new ArrayList<>();
		SearchResult page = null;
		do {
			Search search = sortedSearch(PAGE, 0, false);
			if (page != null) {
				search.setLastResult(page);
			}
			page = nodeExtension.getClient().search(search);
			ids.addAll(page.getUniqueIds());
		}
		while (page.hasResults());

		Assertions.assertEquals(DOCS, ids.size());
		Assertions.assertEquals(DOCS, new HashSet<>(ids).size());
	}

	private static SearchResult search(int amount, int start, boolean facet) throws Exception {
		return nodeExtension.getClient().search(sortedSearch(amount, start, facet));
	}

	private static Search sortedSearch(int amount, int start, boolean facet) {
		Search search = new Search(INDEX_NAME).addQuery(new MatchAllQuery()).addSort(new Sort("year")).setAmount(amount).setStart(start)
				.setDontCache(true).setRealtime(true);
		if (facet) {
			search.addCountFacet(new CountFacet("type"));
		}
		return search;
	}
}
