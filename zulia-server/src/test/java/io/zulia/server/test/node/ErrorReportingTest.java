package io.zulia.server.test.node;

import io.grpc.StatusRuntimeException;
import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.BatchDelete;
import io.zulia.client.command.builder.ScoredQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.server.test.node.shared.NodeExtension;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;

/** Errors reach the client with their status and reason, even when the reason is long. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class ErrorReportingTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(1);

	private static final String INDEX_NAME = "errorReporting";

	@Test
	@Order(1)
	public void createIndex() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
		indexConfig.setIndexName(INDEX_NAME);
		indexConfig.setNumberOfShards(1);
		zuliaWorkPool.createIndex(indexConfig);
	}

	@Test
	@Order(2)
	public void malformedQueryIsInvalidArgument() {
		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> search("title:(cancer"));
		// clients match on this text to tell a bad query from a server failure
		Assertions.assertTrue(e.getMessage().contains("Syntax Error, cannot parse"), e.getMessage());
		Assertions.assertTrue(e.getMessage().contains("title:(cancer"), e.getMessage());
	}

	@Test
	@Order(3)
	public void longMalformedQueryKeepsItsReason() {
		// a generated query far over the 8 KiB gRPC trailer limit with one unclosed quote
		String query = "title:(" + "lung ".repeat(4000) + "\"cancer)";
		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> search(query));
		Assertions.assertTrue(e.getMessage().contains("Syntax Error, cannot parse"), e.getMessage());
		Assertions.assertTrue(e.getMessage().contains("Lexical error"), e.getMessage());
		Assertions.assertTrue(e.getMessage().contains("(" + query.length() + " characters)"), e.getMessage());
	}

	@Test
	@Order(4)
	public void longErrorMessageIsTruncated() {
		String indexName = "missing" + "x".repeat(10_000);
		Exception e = Assertions.assertThrows(Exception.class, () -> nodeExtension.getClient().getIndexConfig(indexName));
		Assertions.assertFalse(e instanceof StatusRuntimeException, "the server reason must arrive instead of a transport failure: " + e);
		Assertions.assertTrue(e.getMessage().contains("truncated from"), e.getMessage());
	}

	@Test
	@Order(5)
	public void batchDeleteErrorKeepsItsReason() {
		BatchDelete batchDelete = new BatchDelete().addDeleteDocumentsFromUniqueIds(List.of("1"), "missingIndex");
		Exception e = Assertions.assertThrows(Exception.class, () -> nodeExtension.getClient().batchDelete(batchDelete));
		Assertions.assertTrue(e.getMessage().contains("Index <missingIndex> does not exist"), e.getMessage());
	}

	private static void search(String query) throws Exception {
		nodeExtension.getClient().search(new Search(INDEX_NAME).addQuery(new ScoredQuery(query)));
	}
}
