package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.BatchDelete;
import io.zulia.client.command.BatchFetch;
import io.zulia.client.command.DeleteFromIndex;
import io.zulia.client.command.DeleteFull;
import io.zulia.client.command.Fetch;
import io.zulia.client.command.FetchAllAssociated;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.BatchDeleteGroupBuilder;
import io.zulia.client.command.builder.BatchFetchGroupBuilder;
import io.zulia.client.command.builder.CountFacet;
import io.zulia.client.command.builder.FilterQuery;
import io.zulia.client.command.builder.NumericStat;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.result.AssociatedResult;
import io.zulia.client.result.BatchDeleteResult;
import io.zulia.client.result.BatchFetchResult;
import io.zulia.client.result.FetchResult;
import io.zulia.client.result.SearchResult;
import io.zulia.doc.AssociatedBuilder;
import io.zulia.doc.ResultDocBuilder;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.FetchType;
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
import java.util.Map;
import java.util.stream.Collectors;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class GeneralFeaturesTest {

	@RegisterExtension
	static final NodeExtension nodeExtension = new NodeExtension(3);

	public static final String INDEX_NAME = "generalFeatures";

	private static final int UNIQUE_DOCS = 5;

	@Test
	@Order(1)
	public void createIndex() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD).sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("category").indexAs(DefaultAnalyzers.STANDARD).facet());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("type").indexAs(DefaultAnalyzers.LC_KEYWORD).facet());
		indexConfig.addFieldConfig(FieldConfigBuilder.createDouble("rating").index().sort());
		indexConfig.setIndexName(INDEX_NAME);
		indexConfig.setNumberOfShards(1);
		indexConfig.setShardCommitInterval(20);

		zuliaWorkPool.createIndex(indexConfig);
	}

	@Test
	@Order(2)
	public void index() throws Exception {
		indexRecord(1, "Java Programming", "tech", "book", 4.5);
		indexRecord(2, "Python Basics", "tech", "book", 3.8);
		indexRecord(3, "Cooking Guide", "food", "article", 4.2);
		indexRecord(4, "Travel Tips", "travel", "article", 3.5);
		indexRecord(5, "Data Science", "tech", "book", 4.9);

		// Store associated text files for docs 1 and 2
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		Store store1 = new Store("1", INDEX_NAME);
		store1.addAssociatedDocument(AssociatedBuilder.newBuilder().setFilename("notes.txt").setDocument("Java is great"));
		zuliaWorkPool.store(store1);

		Store store2 = new Store("2", INDEX_NAME);
		store2.addAssociatedDocument(AssociatedBuilder.newBuilder().setFilename("notes.txt").setDocument("Python is easy"));
		store2.addAssociatedDocument(AssociatedBuilder.newBuilder().setFilename("summary.txt").setDocument("A beginner guide"));
		zuliaWorkPool.store(store2);
	}

	private void indexRecord(int id, String title, String category, String type, double rating) throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();
		String uniqueId = String.valueOf(id);

		Document mongoDocument = new Document();
		mongoDocument.put("id", uniqueId);
		mongoDocument.put("title", title);
		mongoDocument.put("category", category);
		mongoDocument.put("type", type);
		mongoDocument.put("rating", rating);

		Store s = new Store(uniqueId, INDEX_NAME);
		s.setResultDocument(ResultDocBuilder.newBuilder().setDocument(mongoDocument));
		zuliaWorkPool.store(s);
	}

	@Test
	@Order(3)
	public void documentFieldFilteringTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// Whitelist: fetch only specific fields
		Fetch fetch = new Fetch("1", INDEX_NAME);
		fetch.addDocumentField("title");
		fetch.setRealtime(true);
		FetchResult fetchResult = zuliaWorkPool.fetch(fetch);
		Document doc = fetchResult.getDocument();
		Assertions.assertNotNull(doc.getString("title"));
		Assertions.assertNull(doc.getString("category"));
		Assertions.assertNull(doc.get("rating"));
		Assertions.assertNull(doc.getString("id"));

		// Mask: exclude specific fields
		Fetch fetchMasked = new Fetch("1", INDEX_NAME);
		fetchMasked.addDocumentMaskedField("rating");
		fetchMasked.addDocumentMaskedField("category");
		fetchMasked.setRealtime(true);
		FetchResult maskedResult = zuliaWorkPool.fetch(fetchMasked);
		Document maskedDoc = maskedResult.getDocument();
		Assertions.assertNotNull(maskedDoc.getString("title"));
		Assertions.assertNotNull(maskedDoc.getString("id"));
		Assertions.assertNull(maskedDoc.get("rating"));
		Assertions.assertNull(maskedDoc.getString("category"));

		// Search with document fields (whitelist)
		Search search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addDocumentFields("title", "rating");
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());
		for (Document searchDoc : searchResult.getDocuments()) {
			Assertions.assertNotNull(searchDoc.getString("title"));
			Assertions.assertNotNull(searchDoc.get("rating"));
			Assertions.assertNull(searchDoc.getString("category"));
			Assertions.assertNull(searchDoc.getString("id"));
		}

		// Search with masked fields (blacklist)
		Search searchMasked = new Search(INDEX_NAME).setAmount(10);
		searchMasked.addDocumentMaskedField("rating");
		SearchResult maskedSearchResult = zuliaWorkPool.search(searchMasked);
		Assertions.assertEquals(UNIQUE_DOCS, maskedSearchResult.getTotalHits());
		for (Document searchDoc : maskedSearchResult.getDocuments()) {
			Assertions.assertNotNull(searchDoc.getString("title"));
			Assertions.assertNotNull(searchDoc.getString("id"));
			Assertions.assertNull(searchDoc.get("rating"));
		}
	}

	@Test
	@Order(4)
	public void batchFetchTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// Batch fetch by unique IDs using custom Fetch objects with realtime
		BatchFetch batchFetch = new BatchFetch();
		for (String id : List.of("1", "3", "5")) {
			Fetch f = new Fetch(id, INDEX_NAME);
			f.setRealtime(true);
			batchFetch.addFetches(List.of(f));
		}
		BatchFetchResult batchResult = zuliaWorkPool.batchFetch(batchFetch);
		List<FetchResult> results = batchResult.getFetchResults();
		Assertions.assertEquals(3, results.size());
		Assertions.assertTrue(results.stream().allMatch(FetchResult::hasResultDocument));

		// Batch fetch from search results
		Search search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addQuery(new FilterQuery("category:tech"));
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());

		BatchFetch batchFromSearch = new BatchFetch().addFetchDocumentsFromResults(searchResult);
		BatchFetchResult searchBatchResult = zuliaWorkPool.batchFetch(batchFromSearch);
		List<FetchResult> searchFetchResults = searchBatchResult.getFetchResults();
		Assertions.assertEquals(3, searchFetchResults.size());

		// Convenience method: batch fetch by IDs (works after data is committed)
		BatchFetch batchById = new BatchFetch();
		batchById.addFetchDocumentsFromUniqueIds(List.of("1", "2", "3", "4", "5"), INDEX_NAME);
		BatchFetchResult allResult = zuliaWorkPool.batchFetch(batchById);
		Assertions.assertEquals(UNIQUE_DOCS, allResult.getFetchResults().size());
	}

	@Test
	@Order(5)
	public void batchFetchUsesThePrimaryReplicaSettingsOfEachEntry() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		BatchFetch available = new BatchFetch().addFetchGroup(group(PrimaryReplicaSettings.PRIMARY_IF_AVAILABLE))
				.addFetches(List.of(fetch(PrimaryReplicaSettings.PRIMARY_ONLY)));
		List<FetchResult> results = zuliaWorkPool.batchFetch(available).getFetchResults();
		Assertions.assertEquals(3, results.size());
		Assertions.assertTrue(results.stream().allMatch(FetchResult::hasResultDocument));

		// the index has no replicas, so an entry that asks for one has to fail
		List<BatchFetch> needReplica = List.of(new BatchFetch().addFetchGroup(group(PrimaryReplicaSettings.REPLICA_ONLY)),
				new BatchFetch().addFetchGroup(group(PrimaryReplicaSettings.PRIMARY_ONLY)).addFetchGroup(group(PrimaryReplicaSettings.REPLICA_ONLY)),
				new BatchFetch().addFetches(List.of(fetch(PrimaryReplicaSettings.PRIMARY_ONLY))).addFetchGroup(group(PrimaryReplicaSettings.REPLICA_ONLY)),
				new BatchFetch().addFetches(List.of(fetch(PrimaryReplicaSettings.PRIMARY_ONLY), fetch(PrimaryReplicaSettings.REPLICA_ONLY))));
		for (int i = 0; i < needReplica.size(); i++) {
			BatchFetch batchFetch = needReplica.get(i);
			Exception exception = Assertions.assertThrows(Exception.class, () -> zuliaWorkPool.batchFetch(batchFetch), "batch " + i);
			Assertions.assertTrue(exception.getMessage().contains("is offline for <REPLICA_ONLY>"), "batch " + i + ": " + exception.getMessage());
		}
	}

	private static BatchFetchGroupBuilder group(PrimaryReplicaSettings primaryReplicaSettings) {
		return new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).setRealtime(true).setPrimaryReplicaSettings(primaryReplicaSettings);
	}

	private static Fetch fetch(PrimaryReplicaSettings primaryReplicaSettings) {
		return new Fetch("3", INDEX_NAME).setRealtime(true).setPrimaryReplicaSettings(primaryReplicaSettings);
	}

	@Test
	@Order(6)
	public void batchFetchGroupTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// BatchFetchGroupBuilder: fetch all docs with full documents
		BatchFetchGroupBuilder allDocsGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2", "3", "4", "5")).setRealtime(true);
		BatchFetch groupFetch = new BatchFetch().addFetchGroup(allDocsGroup);
		BatchFetchResult groupResult = zuliaWorkPool.batchFetch(groupFetch);
		List<FetchResult> groupResults = groupResult.getFetchResults();
		Assertions.assertEquals(UNIQUE_DOCS, groupResults.size());
		for (FetchResult fr : groupResults) {
			Assertions.assertTrue(fr.hasResultDocument());
			Document doc = fr.getDocument();
			Assertions.assertNotNull(doc.getString("title"));
			Assertions.assertNotNull(doc.getString("category"));
			Assertions.assertNotNull(doc.get("rating"));
		}

		// BatchFetchGroupBuilder with document field filtering (whitelist)
		BatchFetchGroupBuilder fieldsGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2", "3")).addDocumentField("title").setRealtime(true);
		BatchFetch fieldsFetch = new BatchFetch().addFetchGroup(fieldsGroup);
		BatchFetchResult fieldsResult = zuliaWorkPool.batchFetch(fieldsFetch);
		List<FetchResult> fieldsResults = fieldsResult.getFetchResults();
		Assertions.assertEquals(3, fieldsResults.size());
		for (FetchResult fr : fieldsResults) {
			Document doc = fr.getDocument();
			Assertions.assertNotNull(doc.getString("title"));
			Assertions.assertNull(doc.getString("category"), "category should be filtered out");
			Assertions.assertNull(doc.get("rating"), "rating should be filtered out");
		}

		// BatchFetchGroupBuilder with masked fields (blacklist)
		BatchFetchGroupBuilder maskedGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).addDocumentMaskedField("rating")
				.addDocumentMaskedField("category").setRealtime(true);
		BatchFetch maskedFetch = new BatchFetch().addFetchGroup(maskedGroup);
		BatchFetchResult maskedResult = zuliaWorkPool.batchFetch(maskedFetch);
		List<FetchResult> maskedResults = maskedResult.getFetchResults();
		Assertions.assertEquals(2, maskedResults.size());
		for (FetchResult fr : maskedResults) {
			Document doc = fr.getDocument();
			Assertions.assertNotNull(doc.getString("title"));
			Assertions.assertNotNull(doc.getString("id"));
			Assertions.assertNull(doc.get("rating"), "rating should be masked");
			Assertions.assertNull(doc.getString("category"), "category should be masked");
		}

		// Mix: BatchFetchGroupBuilder alongside individual Fetch objects
		BatchFetchGroupBuilder mixGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).setRealtime(true);
		Fetch individualFetch = new Fetch("5", INDEX_NAME);
		individualFetch.setRealtime(true);
		BatchFetch mixFetch = new BatchFetch().addFetchGroup(mixGroup).addFetches(List.of(individualFetch));
		BatchFetchResult mixResult = zuliaWorkPool.batchFetch(mixFetch);
		Assertions.assertEquals(3, mixResult.getFetchResults().size());

		// Multiple groups with different field profiles in the same batch
		BatchFetchGroupBuilder titleOnlyGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "3")).addDocumentField("title").setRealtime(true);
		BatchFetchGroupBuilder fullGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("2", "4")).setRealtime(true);
		BatchFetch multiGroupFetch = new BatchFetch().addFetchGroup(titleOnlyGroup).addFetchGroup(fullGroup);
		BatchFetchResult multiGroupResult = zuliaWorkPool.batchFetch(multiGroupFetch);
		List<FetchResult> multiGroupResults = multiGroupResult.getFetchResults();
		Assertions.assertEquals(4, multiGroupResults.size());

		// Fetch with NONE result type returns no documents (would be used for associated documents only)
		BatchFetchGroupBuilder noneGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).setResultFetchType(FetchType.NONE).setRealtime(true);
		BatchFetch noneFetch = new BatchFetch().addFetchGroup(noneGroup);
		BatchFetchResult noneResult = zuliaWorkPool.batchFetch(noneFetch);
		List<FetchResult> noneResults = noneResult.getFetchResults();
		Assertions.assertEquals(2, noneResults.size());
		for (FetchResult fr : noneResults) {
			Assertions.assertFalse(fr.hasResultDocument());
		}

		// Verify associated docs were stored correctly using single fetch
		FetchResult verifyResult = zuliaWorkPool.fetch(new FetchAllAssociated("2", INDEX_NAME));
		Assertions.assertEquals(2, verifyResult.getAssociatedDocumentCount());

		// Batch fetch with associated documents (all associated files)
		BatchFetchGroupBuilder assocGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).setAssociatedFetchType(FetchType.FULL)
				.setRealtime(true);
		BatchFetch assocFetch = new BatchFetch().addFetchGroup(assocGroup);
		BatchFetchResult assocResult = zuliaWorkPool.batchFetch(assocFetch);
		List<FetchResult> assocResults = assocResult.getFetchResults();
		Assertions.assertEquals(2, assocResults.size());

		// Doc 1 has 1 associated file, doc 2 has 2
		int totalAssocDocs = assocResults.stream().mapToInt(FetchResult::getAssociatedDocumentCount).sum();
		Assertions.assertEquals(3, totalAssocDocs);

		for (FetchResult fr : assocResults) {
			Assertions.assertTrue(fr.hasResultDocument());
			Assertions.assertTrue(fr.getAssociatedDocumentCount() > 0);
			for (AssociatedResult ar : fr.getAssociatedDocuments()) {
				Assertions.assertNotNull(ar.getFilename());
				Assertions.assertTrue(ar.hasDocument());
				Assertions.assertFalse(ar.getDocumentAsUtf8().isEmpty());
			}
		}

		// Batch fetch associated by specific filename
		BatchFetchGroupBuilder fileGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).setAssociatedFetchType(FetchType.FULL)
				.setFilename("notes.txt").setRealtime(true);
		BatchFetch fileFetch = new BatchFetch().addFetchGroup(fileGroup);
		BatchFetchResult fileResult = zuliaWorkPool.batchFetch(fileFetch);
		List<FetchResult> fileResults = fileResult.getFetchResults();
		Assertions.assertEquals(2, fileResults.size());
		for (FetchResult fr : fileResults) {
			Assertions.assertEquals(1, fr.getAssociatedDocumentCount());
			Assertions.assertEquals("notes.txt", fr.getFirstAssociatedDocument().getFilename());
		}

		// Batch fetch with NONE result type + FULL associated (associated docs only)
		BatchFetchGroupBuilder assocOnlyGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("1", "2")).setResultFetchType(FetchType.NONE)
				.setAssociatedFetchType(FetchType.FULL).setRealtime(true);
		BatchFetch assocOnlyFetch = new BatchFetch().addFetchGroup(assocOnlyGroup);
		BatchFetchResult assocOnlyResult = zuliaWorkPool.batchFetch(assocOnlyFetch);
		List<FetchResult> assocOnlyResults = assocOnlyResult.getFetchResults();
		Assertions.assertEquals(2, assocOnlyResults.size());
		for (FetchResult fr : assocOnlyResults) {
			Assertions.assertFalse(fr.hasResultDocument(), "result document should not be fetched");
			Assertions.assertTrue(fr.getAssociatedDocumentCount() > 0, "associated docs should be present");
		}

		// Doc without associated files should return empty associated list
		BatchFetchGroupBuilder noAssocGroup = new BatchFetchGroupBuilder(INDEX_NAME, List.of("3")).setAssociatedFetchType(FetchType.FULL).setRealtime(true);
		BatchFetch noAssocFetch = new BatchFetch().addFetchGroup(noAssocGroup);
		BatchFetchResult noAssocResult = zuliaWorkPool.batchFetch(noAssocFetch);
		List<FetchResult> noAssocResults = noAssocResult.getFetchResults();
		Assertions.assertEquals(1, noAssocResults.size());
		Assertions.assertTrue(noAssocResults.getFirst().hasResultDocument());
		Assertions.assertEquals(0, noAssocResults.getFirst().getAssociatedDocumentCount());
	}

	@Test
	@Order(7)
	public void fetchTellsStoredRecordsFromMissingRecords() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		zuliaWorkPool.store(new Store("metadataOnly", INDEX_NAME, ResultDocBuilder.newBuilder().setMetadata(new Document("owner", "library"))));
		indexRecord(50, "Deleted Record", "temp", "article", 1.0);
		zuliaWorkPool.delete(new DeleteFromIndex("50", INDEX_NAME));

		List<String> uniqueIds = List.of("1", "metadataOnly", "50", "neverStored");

		try {
			for (FetchType fetchType : List.of(FetchType.FULL, FetchType.META, FetchType.ALL)) {
				List<Fetch> fetches = uniqueIds.stream().map(id -> new Fetch(id, INDEX_NAME).setResultFetchType(fetchType).setRealtime(true)).toList();

				List<FetchResult> singleResults = new ArrayList<>();
				for (Fetch fetch : fetches) {
					singleResults.add(zuliaWorkPool.fetch(fetch));
				}
				assertOnlyStoredRecordsAreFound("single " + fetchType, fetchType, singleResults);

				BatchFetch fetchBatch = new BatchFetch().addFetches(fetches);
				assertOnlyStoredRecordsAreFound("batch " + fetchType, fetchType, zuliaWorkPool.batchFetch(fetchBatch).getFetchResults());

				BatchFetch groupBatch = new BatchFetch().addFetchGroup(
						new BatchFetchGroupBuilder(INDEX_NAME, uniqueIds).setResultFetchType(fetchType).setRealtime(true));
				assertOnlyStoredRecordsAreFound("group " + fetchType, fetchType, zuliaWorkPool.batchFetch(groupBatch).getFetchResults());
			}
		}
		finally {
			// the tests that follow count the records
			zuliaWorkPool.delete(new DeleteFromIndex("metadataOnly", INDEX_NAME));
		}
	}

	private static void assertOnlyStoredRecordsAreFound(String message, FetchType fetchType, List<FetchResult> fetchResults) {
		Map<String, Boolean> foundById = fetchResults.stream().collect(Collectors.toMap(FetchResult::getUniqueId, FetchResult::isFound));
		Assertions.assertEquals(Map.of("1", true, "metadataOnly", true, "50", false, "neverStored", false), foundById, message);

		for (FetchResult fetchResult : fetchResults) {
			boolean documentExpected = "1".equals(fetchResult.getUniqueId()) && !FetchType.META.equals(fetchType);
			Assertions.assertEquals(documentExpected, fetchResult.hasResultDocument(), message + " " + fetchResult.getUniqueId());

			if ("metadataOnly".equals(fetchResult.getUniqueId()) && !FetchType.FULL.equals(fetchType)) {
				Assertions.assertEquals("library", fetchResult.getMeta().getString("owner"), message);
			}
		}
	}

	@Test
	@Order(8)
	public void batchDeleteTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// --- Individual addDelete (existing coverage) ---
		indexRecord(100, "To Be Deleted 1", "temp", "article", 1.0);
		indexRecord(101, "To Be Deleted 2", "temp", "article", 1.0);
		indexRecord(102, "To Be Deleted 3", "temp", "article", 1.0);

		Search search = new Search(INDEX_NAME).setRealtime(true);
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS + 3, searchResult.getTotalHits());

		BatchDelete batchDelete = new BatchDelete();
		batchDelete.addDelete(new DeleteFromIndex("100", INDEX_NAME));
		batchDelete.addDelete(new DeleteFromIndex("101", INDEX_NAME));
		batchDelete.addDelete(new DeleteFromIndex("102", INDEX_NAME));
		BatchDeleteResult result = zuliaWorkPool.batchDelete(batchDelete);
		Assertions.assertEquals(3, result.getDeleteCount());

		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());

		// --- BatchDeleteGroupBuilder: basic delete by group ---
		indexRecord(200, "Group Delete 1", "grp", "article", 1.0);
		indexRecord(201, "Group Delete 2", "grp", "article", 1.0);
		indexRecord(202, "Group Delete 3", "grp", "article", 1.0);

		BatchDeleteGroupBuilder groupBuilder = new BatchDeleteGroupBuilder(INDEX_NAME, List.of("200", "201", "202"));
		BatchDelete groupDelete = new BatchDelete().addDeleteGroup(groupBuilder);
		result = zuliaWorkPool.batchDelete(groupDelete);
		Assertions.assertEquals(3, result.getDeleteCount());

		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());

		// --- addDeleteDocumentsFromUniqueIds convenience method ---
		indexRecord(300, "Convenience 1", "conv", "article", 1.0);
		indexRecord(301, "Convenience 2", "conv", "article", 1.0);

		result = zuliaWorkPool.batchDelete(new BatchDelete().addDeleteDocumentsFromUniqueIds(List.of("300", "301"), INDEX_NAME));
		Assertions.assertEquals(2, result.getDeleteCount());

		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());

		// --- Mix: individual addDelete + addDeleteGroup in same batch ---
		indexRecord(400, "Mix Individual", "mix", "article", 1.0);
		indexRecord(401, "Mix Group 1", "mix", "article", 1.0);
		indexRecord(402, "Mix Group 2", "mix", "article", 1.0);

		BatchDelete mixDelete = new BatchDelete();
		mixDelete.addDelete(new DeleteFromIndex("400", INDEX_NAME));
		mixDelete.addDeleteGroup(new BatchDeleteGroupBuilder(INDEX_NAME, List.of("401", "402")));
		result = zuliaWorkPool.batchDelete(mixDelete);
		Assertions.assertEquals(3, result.getDeleteCount());

		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());

		// --- deleteDocumentFromQueryResult groups by index ---
		indexRecord(500, "Search Delete 1", "srch", "article", 1.0);
		indexRecord(501, "Search Delete 2", "srch", "article", 1.0);

		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addQuery(new FilterQuery("category:srch"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(2, searchResult.getTotalHits());

		BatchDelete deleteFromResults = new BatchDelete().deleteDocumentFromQueryResult(searchResult);
		result = zuliaWorkPool.batchDelete(deleteFromResults);
		Assertions.assertEquals(2, result.getDeleteCount());

		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());

		// --- BatchDeleteGroupBuilder: delete associated documents by filename ---
		// Doc 2 has notes.txt and summary.txt associated
		FetchResult fetchResult = zuliaWorkPool.fetch(new FetchAllAssociated("2", INDEX_NAME));
		Assertions.assertEquals(2, fetchResult.getAssociatedDocumentCount());

		BatchDeleteGroupBuilder deleteAssocFile = new BatchDeleteGroupBuilder(INDEX_NAME, List.of("2")).setDeleteDocument(false)
				.setFilename("summary.txt");
		zuliaWorkPool.batchDelete(new BatchDelete().addDeleteGroup(deleteAssocFile));

		fetchResult = zuliaWorkPool.fetch(new FetchAllAssociated("2", INDEX_NAME));
		Assertions.assertEquals(1, fetchResult.getAssociatedDocumentCount());
		Assertions.assertEquals("notes.txt", fetchResult.getFirstAssociatedDocument().getFilename());

		// Doc 2 should still exist as a document
		Fetch fetchDoc2 = new Fetch("2", INDEX_NAME);
		fetchDoc2.setRealtime(true);
		fetchResult = zuliaWorkPool.fetch(fetchDoc2);
		Assertions.assertTrue(fetchResult.hasResultDocument());

		// --- BatchDeleteGroupBuilder: deleteAllAssociated ---
		// Doc 1 has notes.txt associated
		fetchResult = zuliaWorkPool.fetch(new FetchAllAssociated("1", INDEX_NAME));
		Assertions.assertEquals(1, fetchResult.getAssociatedDocumentCount());

		BatchDeleteGroupBuilder deleteAllAssoc = new BatchDeleteGroupBuilder(INDEX_NAME, List.of("1")).setDeleteDocument(false)
				.setDeleteAllAssociated(true);
		zuliaWorkPool.batchDelete(new BatchDelete().addDeleteGroup(deleteAllAssoc));

		fetchResult = zuliaWorkPool.fetch(new FetchAllAssociated("1", INDEX_NAME));
		Assertions.assertEquals(0, fetchResult.getAssociatedDocumentCount());

		// Doc 1 should still exist as a document
		Fetch fetchDoc1 = new Fetch("1", INDEX_NAME);
		fetchDoc1.setRealtime(true);
		fetchResult = zuliaWorkPool.fetch(fetchDoc1);
		Assertions.assertTrue(fetchResult.hasResultDocument());

		// --- BatchDeleteGroupBuilder with DeleteFull via individual addDelete: delete doc + all associated ---
		// Re-add associated for doc 2
		Store store2 = new Store("2", INDEX_NAME);
		store2.addAssociatedDocument(AssociatedBuilder.newBuilder().setFilename("notes.txt").setDocument("restored notes"));
		zuliaWorkPool.store(store2);

		fetchResult = zuliaWorkPool.fetch(new FetchAllAssociated("2", INDEX_NAME));
		Assertions.assertEquals(1, fetchResult.getAssociatedDocumentCount());

		// Use addDelete with DeleteFull alongside a group
		indexRecord(600, "Full Delete Target", "full", "article", 1.0);

		BatchDelete fullMix = new BatchDelete();
		fullMix.addDelete(new DeleteFull("2", INDEX_NAME));
		fullMix.addDeleteGroup(new BatchDeleteGroupBuilder(INDEX_NAME, List.of("600")));
		result = zuliaWorkPool.batchDelete(fullMix);
		Assertions.assertEquals(2, result.getDeleteCount());

		// Doc 2 should be gone
		Fetch fetchDoc2Again = new Fetch("2", INDEX_NAME);
		fetchDoc2Again.setRealtime(true);
		fetchResult = zuliaWorkPool.fetch(fetchDoc2Again);
		Assertions.assertFalse(fetchResult.hasResultDocument());
		Assertions.assertNull(fetchResult.getDocument(), "deleted document must fetch as null, not an empty document");
		Assertions.assertNull(fetchResult.getDocumentAsJson());

		// An ID that never existed behaves the same way
		FetchResult neverStored = zuliaWorkPool.fetch(new Fetch("never-stored-id", INDEX_NAME));
		Assertions.assertFalse(neverStored.hasResultDocument());
		Assertions.assertNull(neverStored.getDocument());

		// Associated docs for doc 2 should be gone
		fetchResult = zuliaWorkPool.fetch(new FetchAllAssociated("2", INDEX_NAME));
		Assertions.assertEquals(0, fetchResult.getAssociatedDocumentCount());

		// Doc 600 should be gone
		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS - 1, searchResult.getTotalHits());

		// Restore doc 2 for downstream tests
		indexRecord(2, "Python Basics", "tech", "book", 3.8);

		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());
	}

	@Test
	@Order(9)
	public void clearIndexTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// Verify documents exist
		Search search = new Search(INDEX_NAME).setRealtime(true);
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(UNIQUE_DOCS, searchResult.getTotalHits());

		// Clear the index
		zuliaWorkPool.clearIndex(INDEX_NAME);

		// Verify all documents are gone
		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(0, searchResult.getTotalHits());

		// Index config should still exist
		Assertions.assertNotNull(zuliaWorkPool.getIndexConfig(INDEX_NAME));
	}

	@Test
	@Order(10)
	public void optimizeAndReindexTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// Re-add documents after clear
		indexRecord(1, "Java Programming", "tech", "book", 4.5);
		indexRecord(2, "Python Basics", "tech", "book", 3.8);
		indexRecord(3, "Cooking Guide", "food", "article", 4.2);

		Search search = new Search(INDEX_NAME).setRealtime(true);
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());

		// Optimize the index
		zuliaWorkPool.optimizeIndex(INDEX_NAME);

		// Documents should still be searchable after optimize
		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());

		// Reindex
		zuliaWorkPool.reindex(INDEX_NAME);

		// Documents should still be searchable after reindex
		search = new Search(INDEX_NAME).setRealtime(true);
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());
	}

	@Test
	@Order(11)
	public void conditionalFacetsTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// After optimizeAndReindexTest, we have 3 docs

		// Per-facet: category with threshold above totalHits (returned), type with threshold below (skipped)
		Search search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addCountFacet(new CountFacet("category").setMaxTotalHitsForFacet(100));
		search.addCountFacet(new CountFacet("type").setMaxTotalHitsForFacet(1));
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());
		Assertions.assertFalse(searchResult.getFacetCounts("category").isEmpty(), "category facet should be returned (threshold 100 >= 3 hits)");
		Assertions.assertNull(searchResult.getFacetCounts("type"), "type facet should be skipped (threshold 1 < 3 hits)");

		// Per-facet: both above threshold → both returned
		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addCountFacet(new CountFacet("category").setMaxTotalHitsForFacet(100));
		search.addCountFacet(new CountFacet("type").setMaxTotalHitsForFacet(100));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertFalse(searchResult.getFacetCounts("category").isEmpty(), "category facet should be returned");
		Assertions.assertFalse(searchResult.getFacetCounts("type").isEmpty(), "type facet should be returned");

		// Per-stat: stat with threshold above (returned), stat with threshold below (skipped)
		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addStat(new NumericStat("rating").setMaxTotalHitsForFacet(100));
		SearchResult resultWithStat = zuliaWorkPool.search(search);
		Assertions.assertFalse(resultWithStat.getStatGroups().isEmpty(), "Stats should be returned (threshold 100 >= 3 hits)");

		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addStat(new NumericStat("rating").setMaxTotalHitsForFacet(1));
		SearchResult resultWithoutStat = zuliaWorkPool.search(search);
		Assertions.assertTrue(resultWithoutStat.getStatGroups().isEmpty(), "Stats should be skipped (threshold 1 < 3 hits)");

		// Default (0) means no limit → facets always returned
		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addCountFacet(new CountFacet("category"));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertFalse(searchResult.getFacetCounts("category").isEmpty(), "Facets should be returned when maxTotalHitsForFacet is 0 (no limit)");

		// Shard-level threshold: maxShardHitsForFacet=1 skips at shard even though maxTotalHitsForFacet=100
		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addCountFacet(new CountFacet("category").setMaxTotalHitsForFacet(100).setMaxShardHitsForFacet(1));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());
		Assertions.assertNull(searchResult.getFacetCounts("category"), "Facet should be skipped at shard level (shard threshold 1 < 3 hits)");

		// Shard-level threshold: maxShardHitsForFacet=0 falls back to maxTotalHitsForFacet
		search = new Search(INDEX_NAME).setAmount(10).setRealtime(true);
		search.addCountFacet(new CountFacet("category").setMaxTotalHitsForFacet(100).setMaxShardHitsForFacet(0));
		searchResult = zuliaWorkPool.search(search);
		Assertions.assertFalse(searchResult.getFacetCounts("category").isEmpty(), "Facet should be returned (shard threshold falls back to 100)");
	}

	@Test
	@Order(12)
	public void restart() throws Exception {
		nodeExtension.restartNodes();
	}

	@Test
	@Order(13)
	public void confirm() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getClient();

		// After restart, documents should persist
		Search search = new Search(INDEX_NAME);
		SearchResult searchResult = zuliaWorkPool.search(search);
		Assertions.assertEquals(3, searchResult.getTotalHits());

		// Field filtering should still work
		Fetch fetch = new Fetch("1", INDEX_NAME);
		fetch.addDocumentField("title");
		FetchResult fetchResult = zuliaWorkPool.fetch(fetch);
		Document doc = fetchResult.getDocument();
		Assertions.assertNotNull(doc.getString("title"));
		Assertions.assertNull(doc.getString("category"));
	}

}
