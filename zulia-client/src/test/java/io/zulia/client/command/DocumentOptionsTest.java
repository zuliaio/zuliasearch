package io.zulia.client.command;

import io.zulia.client.command.builder.BatchFetchGroupBuilder;
import io.zulia.client.command.builder.DocumentOptions;
import io.zulia.client.command.builder.FetchHits;
import io.zulia.client.command.builder.Search;
import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.FetchType;
import io.zulia.message.ZuliaQuery.ScoredResult;
import io.zulia.message.ZuliaServiceOuterClass.BatchFetchGroup;
import io.zulia.message.ZuliaServiceOuterClass.FetchRequest;
import io.zulia.message.ZuliaServiceOuterClass.QueryRequest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class DocumentOptionsTest {

	private static final List<String> FIELDS = List.of("title", "year", "authors");
	private static final List<String> MASKED_FIELDS = List.of("ssn", "email", "phone");

	private static <T extends DocumentOptions> T applyRules(T options) {
		options.addDocumentField("title").addDocumentFields(List.of("year", "authors")).addDocumentMaskedField("ssn")
				.addDocumentMaskedFields(List.of("email", "phone")).setRealtime(true).setResultFetchType(FetchType.ALL)
				.setPrimaryReplicaSettings(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE);
		return options;
	}

	@Test
	public void searchSendsTheSharedRules() {
		QueryRequest request = applyRules(new Search("books")).getRequest();
		Assertions.assertEquals(FIELDS, request.getDocumentFieldsList());
		Assertions.assertEquals(MASKED_FIELDS, request.getDocumentMaskedFieldsList());
		Assertions.assertTrue(request.getRealtime());
		Assertions.assertEquals(FetchType.ALL, request.getResultFetchType());
		Assertions.assertEquals(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE, request.getPrimaryReplicaSettings());
	}

	@Test
	public void fetchSendsTheSharedRules() {
		FetchRequest request = applyRules(new FetchDocument("1", "books")).getRequest();
		Assertions.assertEquals(FIELDS, request.getDocumentFieldsList());
		Assertions.assertEquals(MASKED_FIELDS, request.getDocumentMaskedFieldsList());
		Assertions.assertTrue(request.getRealtime());
		Assertions.assertEquals(FetchType.ALL, request.getResultFetchType());
		Assertions.assertEquals(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE, request.getPrimaryReplicaSettings());
	}

	@Test
	public void batchFetchGroupSendsTheSharedRules() {
		assertGroup(applyRules(new BatchFetchGroupBuilder("books", List.of("1"))).build());
	}

	@Test
	public void fetchHitsSendsTheSharedRules() {
		List<ScoredResult> hits = List.of(ScoredResult.newBuilder().setIndexName("books").setUniqueId("1").build());
		assertGroup(applyRules(new FetchHits(hits)).createBatchFetch(hits).getRequest().getBatchFetchGroup(0));
	}

	@Test
	public void fetchHitsRejectsNone() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> new FetchHits(List.of()).setResultFetchType(FetchType.NONE));
	}

	private static void assertGroup(BatchFetchGroup group) {
		Assertions.assertEquals(FIELDS, group.getDocumentFieldsList());
		Assertions.assertEquals(MASKED_FIELDS, group.getDocumentMaskedFieldsList());
		Assertions.assertTrue(group.getRealtime());
		Assertions.assertEquals(FetchType.ALL, group.getResultFetchType());
		Assertions.assertEquals(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE, group.getPrimaryReplicaSettings());
	}
}
