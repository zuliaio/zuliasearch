package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.CountFacet;
import io.zulia.client.command.builder.DrillDown;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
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

import java.util.List;
import java.util.Map;

/**
 * Two fields that facet into one facet name. The labels of the field configured later replaced those of the earlier
 * one, so the earlier field's values were missing from the counts and from drill down.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class SharedFacetNameTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(1);

	private static final String INDEX_NAME = "sharedFacetName";

	@Test
	@Order(1)
	public void createIndex() throws Exception {
		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("firstAuthor").indexAs(DefaultAnalyzers.LC_KEYWORD).facetAs("author"));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("otherAuthors").indexAs(DefaultAnalyzers.LC_KEYWORD).facetAs("author"));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("firstTopic").indexAs(DefaultAnalyzers.LC_KEYWORD).facetAsHierarchical("topic"));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("otherTopic").indexAs(DefaultAnalyzers.LC_KEYWORD).facetAsHierarchical("topic"));
		indexConfig.setIndexName(INDEX_NAME);
		indexConfig.setNumberOfShards(2);

		nodeExtension.getClient().createIndex(indexConfig);
	}

	@Test
	@Order(2)
	public void index() throws Exception {
		store("1", "Smith", List.of("Jones", "Lee"), "science/physics", "science/chemistry");
		store("2", "Jones", List.of("Smith"), "science/physics", "arts/music");
		// the same author in both fields counts the document once
		store("3", "Lee", List.of("Lee"), "arts/music", "arts/music");
		// a document with only the earlier field, and one with only the later field
		store("4", "Smith", null, "science/physics", null);
		store("5", null, List.of("Jones"), null, "arts/music");
	}

	private static void store(String id, String firstAuthor, List<String> otherAuthors, String firstTopic, String otherTopic) throws Exception {
		Document document = new Document("id", id).append("title", "paper " + id);
		if (firstAuthor != null) {
			document.put("firstAuthor", firstAuthor);
		}
		if (otherAuthors != null) {
			document.put("otherAuthors", otherAuthors);
		}
		if (firstTopic != null) {
			document.put("firstTopic", firstTopic);
		}
		if (otherTopic != null) {
			document.put("otherTopic", otherTopic);
		}
		nodeExtension.getClient().store(new Store(id, INDEX_NAME).setResultDocument(ResultDocBuilder.from(document)));
	}

	@Test
	@Order(3)
	public void countsCoverBothFields() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		SearchResult result = zuliaWorkPool.search(new Search(INDEX_NAME).setRealtime(true).addCountFacet(new CountFacet("author")));
		Assertions.assertEquals(Map.of("Smith", 3L, "Jones", 3L, "Lee", 2L), result.getFacetCountsAsMap("author"));

		result = zuliaWorkPool.search(new Search(INDEX_NAME).setRealtime(true).addCountFacet(new CountFacet("topic")));
		Assertions.assertEquals(Map.of("science", 3L, "arts", 3L), result.getFacetCountsAsMap("topic"));

		result = zuliaWorkPool.search(new Search(INDEX_NAME).setRealtime(true).addCountFacet(new CountFacet("topic", "science")));
		Assertions.assertEquals(Map.of("physics", 3L, "chemistry", 1L), result.getFacetCountsAsMap("topic", "science"));
	}

	@Test
	@Order(4)
	public void drillDownMatchesEitherField() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		Assertions.assertEquals(3, hits(zuliaWorkPool, new DrillDown("author").addValue("Smith")),
				"Smith is first author of two papers and another author of one");
		Assertions.assertEquals(3, hits(zuliaWorkPool, new DrillDown("author").addValue("Jones")),
				"Jones is first author of one paper and another author of two");
		Assertions.assertEquals(2, hits(zuliaWorkPool, new DrillDown("author").addValue("Lee")),
				"Lee is in both fields of paper 3, which counts once, and another author of paper 1");
		Assertions.assertEquals(1, hits(zuliaWorkPool, new DrillDown("topic").addValue("science", "chemistry")),
				"chemistry is only in the later field, on paper 1");
		Assertions.assertEquals(3, hits(zuliaWorkPool, new DrillDown("topic").addValue("science", "physics")),
				"physics is only in the earlier field, on papers 1, 2 and 4");
		Assertions.assertEquals(3, hits(zuliaWorkPool, new DrillDown("topic").addValue("arts")),
				"arts is in both fields of paper 3 and in the later field of papers 2 and 5");
	}

	private static long hits(ZuliaWorkPool zuliaWorkPool, DrillDown drillDown) throws Exception {
		return zuliaWorkPool.search(new Search(INDEX_NAME).setRealtime(true).addFacetDrillDown(drillDown)).getTotalHits();
	}
}
