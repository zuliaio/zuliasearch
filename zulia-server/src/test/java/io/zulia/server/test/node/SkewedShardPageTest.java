package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.MatchAllQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.command.builder.Sort;
import io.zulia.client.command.builder.TermQuery;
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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/**
 * A page comes back full when most of its hits sit on one shard.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class SkewedShardPageTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(3);

	private static final String INDEX_NAME = "skewedShardPage";
	private static final int SHARDS = 4;
	private static final int DOCS = 1200;
	private static final int PAGE = 250;

	private static List<List<String>> idsByShard;

	@Test
	@Order(1)
	public void createIndex() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("id");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		indexConfig.setIndexName(INDEX_NAME);
		indexConfig.setNumberOfShards(SHARDS);
		zuliaWorkPool.createIndex(indexConfig);

		for (int i = 0; i < DOCS; i++) {
			Document document = new Document();
			document.put("id", "doc" + i);
			zuliaWorkPool.store(new Store("doc" + i, INDEX_NAME, ResultDocBuilder.from(document)));
		}

		Search all = new Search(INDEX_NAME).addQuery(new MatchAllQuery()).setAmount(DOCS).setDontCache(true).setRealtime(true);
		Map<Integer, List<String>> byShard = new HashMap<>();
		for (CompleteResult result : zuliaWorkPool.search(all).getCompleteResults()) {
			byShard.computeIfAbsent(result.getShard(), _ -> new ArrayList<>()).add(result.getUniqueId());
		}
		Assertions.assertEquals(SHARDS, byShard.size());

		// biggest shard first
		idsByShard = byShard.values().stream().sorted(Comparator.comparingInt((List<String> ids) -> ids.size()).reversed()).toList();
		Assertions.assertTrue(idsByShard.getFirst().size() >= PAGE, "the biggest shard holds a full page");
	}

	@Test
	@Order(2)
	public void pageMostlyOnOneShard() throws Exception {
		List<String> ids = skewedIds(200);
		assertReturnsAll(ids, idSearch(ids));
	}

	@Test
	@Order(3)
	public void pageOnlyOnOneShard() throws Exception {
		List<String> ids = skewedIds(PAGE);
		assertReturnsAll(ids, idSearch(ids));
	}

	@Test
	@Order(4)
	public void sortedPageMostlyOnOneShard() throws Exception {
		List<String> ids = skewedIds(200);
		assertReturnsAll(ids, idSearch(ids).addSort(new Sort("id")));
	}

	@Test
	@Order(5)
	public void startPageMostlyOnOneShard() throws Exception {
		List<String> ids = skewedIds(200);
		List<String> first = nodeExtension.getClient().search(idSearch(ids).addSort(new Sort("id")).setAmount(100)).getUniqueIds();
		List<String> second = nodeExtension.getClient().search(idSearch(ids).addSort(new Sort("id")).setAmount(PAGE - 100).setStart(100)).getUniqueIds();

		List<String> expected = ids.stream().sorted().toList();
		Assertions.assertEquals(expected.subList(0, 100), first);
		Assertions.assertEquals(expected.subList(100, PAGE), second);
	}

	/**
	 * A page of ids with the given number from the biggest shard and the rest from the next one.
	 */
	private static List<String> skewedIds(int fromBiggestShard) {
		List<String> ids = new ArrayList<>(idsByShard.get(0).subList(0, fromBiggestShard));
		ids.addAll(idsByShard.get(1).subList(0, PAGE - fromBiggestShard));
		return ids;
	}

	private static Search idSearch(List<String> ids) {
		return new Search(INDEX_NAME).addQuery(new TermQuery("id").addTerms(ids)).setAmount(PAGE).setDontCache(true).setRealtime(true);
	}

	private static void assertReturnsAll(List<String> ids, Search search) throws Exception {
		SearchResult searchResult = nodeExtension.getClient().search(search);
		Assertions.assertEquals(ids.size(), searchResult.getTotalHits());
		Assertions.assertEquals(ids.size(), searchResult.getUniqueIds().size(), "every listed id comes back in one page");
		Assertions.assertEquals(new HashSet<>(ids), new HashSet<>(searchResult.getUniqueIds()));
	}
}
