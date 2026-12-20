package io.zulia.server.index;

import io.zulia.client.command.builder.CountFacet;
import io.zulia.client.command.builder.DrillDown;
import io.zulia.client.command.builder.NumericStat;
import io.zulia.client.command.builder.StatFacet;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaQuery.FacetRequest;
import io.zulia.server.config.ServerIndexConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class FacetRequestValidatorTest {

	private static final String INDEX_NAME = "books";

	private static final ServerIndexConfig INDEX_CONFIG = indexConfig();

	private static ServerIndexConfig indexConfig() {
		ClientIndexConfig config = new ClientIndexConfig();
		config.setIndexName(INDEX_NAME);
		config.addFieldConfig(FieldConfigBuilder.createString("title").indexAs("standard"));
		config.addFieldConfig(FieldConfigBuilder.createString("genre").facet());
		config.addFieldConfig(FieldConfigBuilder.createString("category").facetHierarchical());
		config.addFieldConfig(FieldConfigBuilder.createDouble("price").index().sort());
		// two fields share the facet name topic, one flat and one hierarchical
		config.addFieldConfig(FieldConfigBuilder.createString("tag").facetAs("topic"));
		config.addFieldConfig(FieldConfigBuilder.createString("shelf").facetAsHierarchical("topic"));
		return new ServerIndexConfig(config.getIndexSettings());
	}

	private static void validate(FacetRequest.Builder facetRequest) {
		FacetRequestValidator.validate(facetRequest.build(), INDEX_CONFIG, INDEX_NAME);
	}

	private static void assertRejected(FacetRequest.Builder facetRequest, String expectedMessage) {
		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> validate(facetRequest));
		Assertions.assertEquals(expectedMessage, e.getMessage());
	}

	@Test
	public void acceptsRequestsTheIndexCanAnswer() {
		validate(FacetRequest.newBuilder());
		validate(FacetRequest.newBuilder().addCountRequest(new CountFacet("genre").getFacetCount()));
		validate(FacetRequest.newBuilder().addCountRequest(new CountFacet("category", "fiction").getFacetCount()));
		validate(FacetRequest.newBuilder().addStatRequest(new NumericStat("price").getStatRequest()));
		validate(FacetRequest.newBuilder().addStatRequest(new StatFacet("price", "genre").getStatRequest()));
		validate(FacetRequest.newBuilder().addStatRequest(new StatFacet("price", "category", "fiction").getStatRequest()));
		validate(FacetRequest.newBuilder().addDrillDown(new DrillDown("genre").addValue("fantasy").getDrillDown()));
		validate(FacetRequest.newBuilder().addDrillDown(new DrillDown("category").addValue("fiction", "fantasy").getDrillDown()));
	}

	@Test
	public void rejectsAFieldThatIsNotAFacet() {
		assertRejected(FacetRequest.newBuilder().addCountRequest(new CountFacet("title").getFacetCount()),
				"Count facet field <title> is not defined as a facetable field in index <books>");
		assertRejected(FacetRequest.newBuilder().addStatRequest(new StatFacet("price", "genres").getStatRequest()),
				"Stat facet field <genres> is not defined as a facetable field in index <books>");
		assertRejected(FacetRequest.newBuilder().addDrillDown(new DrillDown("genres").addValue("fantasy").getDrillDown()),
				"Drill down field <genres> is not defined as a facetable field in index <books>");
		// a drill down that excludes matches is checked too
		assertRejected(FacetRequest.newBuilder().addDrillDown(new DrillDown("genres").addValue("fantasy").exclude().getDrillDown()),
				"Drill down field <genres> is not defined as a facetable field in index <books>");
	}

	@Test
	public void rejectsAPathOnAFlatFacet() {
		String expecting = " but the facet is not hierarchical in index <books>.  Expecting no path, or a facet configured as hierarchical";
		assertRejected(FacetRequest.newBuilder().addCountRequest(new CountFacet("genre", "fiction", "fantasy").getFacetCount()),
				"Count facet on <genre> has the path <fiction/fantasy>" + expecting);
		assertRejected(FacetRequest.newBuilder().addStatRequest(new StatFacet("price", "genre", "fiction").getStatRequest()),
				"Stat facet on <genre> has the path <fiction>" + expecting);
		assertRejected(FacetRequest.newBuilder().addDrillDown(new DrillDown("genre").addValue("fiction", "fantasy").getDrillDown()),
				"Drill down on <genre> has the path <fantasy>" + expecting);
		// one bad value among good ones is enough
		assertRejected(FacetRequest.newBuilder().addDrillDown(new DrillDown("genre").addValue("fantasy").addValue("fiction", "fantasy").getDrillDown()),
				"Drill down on <genre> has the path <fantasy>" + expecting);
	}

	@Test
	public void aFacetNameSharedWithAHierarchicalFieldTakesAPath() {
		Assertions.assertTrue(INDEX_CONFIG.isHierarchicalFacet("topic"));
		Assertions.assertFalse(INDEX_CONFIG.isHierarchicalFacet("genre"));
		Assertions.assertFalse(INDEX_CONFIG.isHierarchicalFacet("title"));
		validate(FacetRequest.newBuilder().addCountRequest(new CountFacet("topic", "science").getFacetCount()));
	}

}
