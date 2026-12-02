package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.ZuliaConstants;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.FilterQuery;
import io.zulia.client.command.builder.MatchAllQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.command.builder.Sort;
import io.zulia.client.command.builder.TermQuery;
import io.zulia.client.command.factory.Terms;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.result.SearchResult;
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaIndex;
import io.zulia.server.test.node.shared.NodeExtension;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TermQueryTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(3);

	public static final String TERM_QUERY_TEST = "tqTest";

	private static final int UNIQUE_DOCS = 9;

	private static final int REPEATS = 40;

	@Test
	@Order(1)
	public void createIndex() throws Exception {

		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(
				FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.KEYWORD, "id").sortAs(ZuliaIndex.SortAs.StringHandling.LOWERCASE_FOLDING, "id"));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("field1").indexAs(DefaultAnalyzers.STANDARD));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("field2").indexAs(DefaultAnalyzers.LC_KEYWORD));
		// the lowercase sort lets a lowercase keyword term set also check doc values
		indexConfig.addFieldConfig(
				FieldConfigBuilder.createString("field3").indexAs(DefaultAnalyzers.LC_KEYWORD).sortAs(ZuliaIndex.SortAs.StringHandling.LOWERCASE));

		indexConfig.setIndexName(TERM_QUERY_TEST);
		indexConfig.setNumberOfShards(1);
		indexConfig.setShardCommitInterval(20); //force some commits

		zuliaWorkPool.createIndex(indexConfig);
	}

	@Test
	@Order(2)
	public void index() throws Exception {

		for (int i = 0; i < REPEATS; i++) {
			indexRecord(1 + (i * UNIQUE_DOCS), "abc", "DEF");
			indexRecord(2 + (i * UNIQUE_DOCS), "def", "aaa");
			indexRecord(3 + (i * UNIQUE_DOCS), "rrr abc", "sss");
			indexRecord(4 + (i * UNIQUE_DOCS), "abc", "rqs");
			indexRecord(5 + (i * UNIQUE_DOCS), "rrr", "tuv");
			indexRecord(6 + (i * UNIQUE_DOCS), "wew", "sss");
			indexRecord(7 + (i * UNIQUE_DOCS), "weee", "def");
			indexRecord(8 + (i * UNIQUE_DOCS), "dd", "ss");
			indexRecord(9 + (i * UNIQUE_DOCS), "aa", "qq");
		}

	}

	private void indexRecord(int id, String field1, String field2) throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		String uniqueId = id + "-i";

		Document mongoDocument = new Document();
		mongoDocument.put("id", uniqueId);
		mongoDocument.put("field1", field1);
		mongoDocument.put("field2", field2);
		mongoDocument.put("field3", field2);

		Store s = new Store(uniqueId, TERM_QUERY_TEST);

		ResultDocBuilder resultDocumentBuilder = ResultDocBuilder.newBuilder().setDocument(mongoDocument);
		s.setResultDocument(resultDocumentBuilder);
		zuliaWorkPool.store(s);

	}

	@Test
	@Order(3)
	public void searchTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		//run the first search with realtime to force seeing latest changes without waiting for a commit
		Search search = new Search(TERM_QUERY_TEST).setRealtime(true);
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1").addTerms("abc", "def"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(4 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerms("def"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(2 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1", "field2").addTerms("abc", "def"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(5 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1", "field2").addTerms("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(
				new TermQuery("field1", "field2").addTerms("abc", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(
				new TermQuery("field1", "field2").addTerms("abc", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerms("def", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(2 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(
				new TermQuery("id").addTerms("def", "1-i", "2-i", "3-i", "4-i", "5-i", "6-i", "7-i", "8-i", "9-i", "10-i", "11-i", "12-i", "13-i", "14-i",
						"15-i", "16-i"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		search.setDebug(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(16, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("id").addTerms("a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9", "a10", "a11", "a12", "a13", "a14", "a15", "16-i"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(1, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(
				new TermQuery("zuliaId").addTerms("a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9", "a10", "a11", "a12", "a13", "a14", "a15", "16-i"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(1, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery("""
				id:zl:tq(blah "1-i" "2-i" "3-i" "4-i" "5-i" "6-i" "7-i" "8-i" "9-i" "10-i" "11-i" "12-i" "13-i" "14-i" "15-i" "16-i")
				"""));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(16, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery("""
				zl:tq(blah "1-i" "2-i" "3-i" "4-i" "5-i" "6-i" "7-i" "8-i" "9-i" "10-i" "11-i" "12-i" "13-i" "14-i" "15-i" "16-i")
				""").addQueryField("id"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(16, searchResult.getTotalHits());

		List<String> terms = List.of("blah", "1-i", "2-i", "3-i", "4-i", "5-i", "6-i", "7-i", "8-i", "9-i", "10-i", "11-i", "12-i", "13-i", "14-i", "15-i",
				"16-i");

		String termsQuery = Terms.withField("id").of(terms).asString();
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery(termsQuery));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(16, searchResult.getTotalHits());

		termsQuery = Terms.defaultFields().of(terms).asString();
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery(termsQuery).addQueryField("id"));
		search.addSort(new Sort(ZuliaConstants.SCORE_FIELD));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(16, searchResult.getTotalHits());

	}

	@Test
	@Order(4)
	public void excludeTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// TermQuery exclude: NOT field1 in ("abc", "def")
		// field1 uses STANDARD analyzer. "abc" matches ids 1,3,4. "def" matches id 2. Total = 4 per repeat.
		// Exclude gives 9-4 = 5 per repeat
		Search search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1").addTerms("abc", "def").exclude());
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals((UNIQUE_DOCS - 4) * REPEATS, searchResult.getTotalHits());

		// TermQuery exclude on field2: NOT field2 in ("def"). field2 "def" matches ids 1,7 = 2 per repeat
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerm("def").exclude());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals((UNIQUE_DOCS - 2) * REPEATS, searchResult.getTotalHits());

		// Combined: field1 in ("abc") AND NOT field2 in ("sss")
		// field1 "abc" = ids 1,3,4. field2 "sss" = ids 3,6. Exclude sss from abc set removes id 3. Result = ids 1,4 = 2 per repeat
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1").addTerm("abc"));
		search.addQuery(new TermQuery("field2").addTerm("sss").exclude());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(2 * REPEATS, searchResult.getTotalHits());

		// Multi-field exclude: NOT (field1 OR field2) in ("abc", "def")
		// field1 "abc": ids 1,3,4. field1 "def": id 2. field2 "def": ids 1,7. Union = ids 1,2,3,4,7 = 5 per repeat
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1", "field2").addTerms("abc", "def").exclude());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals((UNIQUE_DOCS - 5) * REPEATS, searchResult.getTotalHits());

		// All-negative: TermQuery exclude + FilterQuery exclude with MatchAllQuery base
		// Exclude field1="abc" (ids 1,3,4) AND exclude field2="sss" (ids 3,6)
		// Union of excluded = ids 1,3,4,6 = 4 per repeat. Remaining = 5 per repeat
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1").addTerm("abc").exclude());
		search.addQuery(new FilterQuery("field2:sss").exclude());
		search.addQuery(new MatchAllQuery());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals((UNIQUE_DOCS - 4) * REPEATS, searchResult.getTotalHits());

		// Chaining: exclude then include toggles back to positive
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1").addTerms("abc", "def").exclude().include());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(4 * REPEATS, searchResult.getTotalHits());
	}

	@Test
	@Order(5)
	public void normalizedTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// field2 uses the lowercase keyword analyzer. "DEF" and "def" are both indexed as "def", ids 1 and 7.
		// a term set is verbatim unless asked otherwise, so the uppercase term matches nothing
		Search search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerms("DEF"));
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerms("DEF").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(2 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerms("DEF").normalized().verbatim());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field2").addTerms("DEF").normalized().exclude());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals((UNIQUE_DOCS - 2) * REPEATS, searchResult.getTotalHits());

		// field2 "aaa" is id 2
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery("field2:zl:ntq(DEF Aaa)"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery("field2:zl:tq(DEF Aaa)"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery(Terms.withField("field2").of("DEF", "Aaa").normalized().asString()));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3 * REPEATS, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery(Terms.withField("field2").of("DEF", "Aaa").normalized().exclude().asString()));
		search.addQuery(new MatchAllQuery());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals((UNIQUE_DOCS - 3) * REPEATS, searchResult.getTotalHits());

		// field3 holds the same values with a lowercase sort, so the term set can also be checked against doc values
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field3").addTerms("DEF").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(2 * REPEATS, searchResult.getTotalHits());

		// one id leads the search, which is the case where the doc values side does the check
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("id").addTerm("1-i"));
		search.addQuery(new TermQuery("field3").addTerms("DEF").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(1, searchResult.getTotalHits());

		// id 2 holds "aaa", so the same term set finds nothing
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("id").addTerm("2-i"));
		search.addQuery(new TermQuery("field3").addTerms("DEF").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		// the id field uses the keyword analyzer, which has no filters, so normalized terms keep their case
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("id").addTerms("1-I").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("id").addTerms("1-i").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(1, searchResult.getTotalHits());

		// field1 uses the standard analyzer. "abc" is ids 1, 3 and 4.
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1").addTerms("ABC").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3 * REPEATS, searchResult.getTotalHits());

		// a value is one term and is never split into words, so "rrr abc" does not find id 3 the way a phrase would
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery("field1:zl:ntq(\"RRR ABC\")"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new FilterQuery(Terms.defaultFields().of("DEF", "Aaa").normalized().asString()).addQueryField("field2"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3 * REPEATS, searchResult.getTotalHits());

		// each field normalizes with its own analyzer, the same five ids as the lowercase terms in searchTest
		search = new Search(TERM_QUERY_TEST);
		search.addQuery(new TermQuery("field1", "field2").addTerms("ABC", "Def").normalized());
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(5 * REPEATS, searchResult.getTotalHits());
	}

	@Test
	@Order(6)
	public void restart() throws Exception {
		nodeExtension.restartNodes();
	}

	@Test
	@Order(7)
	public void confirm() throws Exception {
		searchTest();
		excludeTest();
		normalizedTest();
	}

}
