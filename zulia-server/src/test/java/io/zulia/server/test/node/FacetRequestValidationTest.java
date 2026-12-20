package io.zulia.server.test.node;

import io.zulia.client.command.Store;
import io.zulia.client.command.builder.CountFacet;
import io.zulia.client.command.builder.DrillDown;
import io.zulia.client.command.builder.Search;
import io.zulia.client.command.builder.StatFacet;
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

import java.util.Map;

/**
 * A facet request the index cannot answer is an error for the client, and not an empty result.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class FacetRequestValidationTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(1);

	private static final String INDEX_NAME = "facetRequestValidationTest";

	@Test
	@Order(1)
	public void createIndexAndStore() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.setIndexName(INDEX_NAME);
		indexConfig.setNumberOfShards(2);
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs("standard"));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("genre").facet());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("category").facetHierarchical());
		indexConfig.addFieldConfig(FieldConfigBuilder.createDouble("price").index().sort());
		zuliaWorkPool.createIndex(indexConfig);

		store("1", "The Hobbit", "fantasy", "fiction/fantasy", 12.5);
		store("2", "Dune", "science fiction", "fiction/science fiction", 9.0);
		store("3", "Cosmos", "science", "nonfiction/science", 15.0);
	}

	private void store(String id, String title, String genre, String category, double price) throws Exception {
		Document document = new Document("id", id).append("title", title).append("genre", genre).append("category", category).append("price", price);
		nodeExtension.getClient().store(new Store(id, INDEX_NAME).setResultDocument(ResultDocBuilder.from(document)));
	}

	@Test
	@Order(2)
	public void validRequestsStillWork() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		Search search = search().addCountFacet(new CountFacet("genre")).addCountFacet(new CountFacet("category", "fiction"))
				.addStat(new StatFacet("price", "genre")).addStat(new StatFacet("price", "category", "fiction"));
		SearchResult result = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, result.getTotalHits());
		Assertions.assertEquals(Map.of("fantasy", 1L, "science fiction", 1L, "science", 1L), result.getFacetCountsAsMap("genre"));
		Assertions.assertEquals(Map.of("fantasy", 1L, "science fiction", 1L), result.getFacetCountsAsMap("category", "fiction"));

		search = search().addFacetDrillDown(new DrillDown("genre").addValue("fantasy"));
		Assertions.assertEquals(1, zuliaWorkPool.search(search).getTotalHits());

		search = search().addFacetDrillDown(new DrillDown("category").addValue("fiction"));
		Assertions.assertEquals(2, zuliaWorkPool.search(search).getTotalHits());

		search = search().addFacetDrillDown(new DrillDown("category").addValue("fiction", "fantasy"));
		Assertions.assertEquals(1, zuliaWorkPool.search(search).getTotalHits());

		// a value that no document holds is still an empty result
		search = search().addFacetDrillDown(new DrillDown("genre").addValue("poetry"));
		Assertions.assertEquals(0, zuliaWorkPool.search(search).getTotalHits());
	}

	@Test
	@Order(3)
	public void aFieldThatIsNotAFacetIsRejected() {
		String notAFacet = "is not defined as a facetable field in index <" + INDEX_NAME + ">";

		// misspelled
		assertRejected(search().addFacetDrillDown(new DrillDown("genres").addValue("fantasy")), "Drill down field <genres> " + notAFacet);
		// indexed but not a facet
		assertRejected(search().addFacetDrillDown(new DrillDown("title").addValue("Dune")), "Drill down field <title> " + notAFacet);
		assertRejected(search().addFacetDrillDown(new DrillDown("genres").addValue("fantasy").exclude()), "Drill down field <genres> " + notAFacet);
		assertRejected(search().addCountFacet(new CountFacet("genres")), "Count facet field <genres> " + notAFacet);
		assertRejected(search().addStat(new StatFacet("price", "genres")), "Stat facet field <genres> " + notAFacet);
	}

	@Test
	@Order(4)
	public void aPathOnAFlatFacetIsRejected() {
		String notHierarchical =
				" but the facet is not hierarchical in index <" + INDEX_NAME + ">.  Expecting no path, or a facet configured as hierarchical";

		assertRejected(search().addCountFacet(new CountFacet("genre", "fiction")), "Count facet on <genre> has the path <fiction>" + notHierarchical);
		assertRejected(search().addStat(new StatFacet("price", "genre", "fiction")),
				"Stat facet on <genre> has the path <fiction>" + notHierarchical);
		assertRejected(search().addFacetDrillDown(new DrillDown("genre").addValue("fiction", "fantasy")),
				"Drill down on <genre> has the path <fantasy>" + notHierarchical);
	}

	// realtime, so a search sees the documents stored a moment ago
	private static Search search() {
		return new Search(INDEX_NAME).setRealtime(true);
	}

	private static void assertRejected(Search search, String expectedMessage) {
		Exception e = Assertions.assertThrows(Exception.class, () -> nodeExtension.getClient().search(search));
		Assertions.assertTrue(e.getMessage().contains(expectedMessage), e.getMessage());
	}

}
