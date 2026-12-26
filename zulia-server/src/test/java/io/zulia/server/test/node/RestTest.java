package io.zulia.server.test.node;

import com.google.protobuf.InvalidProtocolBufferException;
import io.zulia.DefaultAnalyzers;
import io.zulia.ZuliaRESTConstants;
import io.zulia.client.command.DeleteAssociated;
import io.zulia.client.command.Store;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.rest.ZuliaRESTClient;
import io.zulia.client.rest.options.SearchREST;
import io.zulia.client.rest.options.TermsRESTOptions;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.message.ZuliaBase.Node;
import io.zulia.message.ZuliaBase.NodeStats;
import io.zulia.message.ZuliaIndex.IndexShardMapping;
import io.zulia.message.ZuliaIndex.ShardMapping;
import io.zulia.message.ZuliaServiceOuterClass.RestIndexSettingsResponse;
import io.zulia.rest.dto.AssociatedMetadataDTO;
import io.zulia.rest.dto.FacetDTO;
import io.zulia.rest.dto.FacetsDTO;
import io.zulia.rest.dto.FieldsDTO;
import io.zulia.rest.dto.HighlightDTO;
import io.zulia.rest.dto.IndexMappingDTO;
import io.zulia.rest.dto.IndexesResponseDTO;
import io.zulia.rest.dto.NodeDTO;
import io.zulia.rest.dto.NodesResponseDTO;
import io.zulia.rest.dto.ScoredResultDTO;
import io.zulia.rest.dto.SearchResultsDTO;
import io.zulia.rest.dto.TermsResponseDTO;
import io.zulia.server.config.cluster.MongoIndexService;
import io.zulia.server.test.node.shared.RestNodeExtension;
import io.zulia.server.test.node.shared.TestHelper;
import io.zulia.server.util.MongoProvider;
import io.zulia.util.ZuliaVersion;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class RestTest {

	@RegisterExtension
	static final RestNodeExtension restNodeExtension = new RestNodeExtension(1);

	@Test
	@Order(1)
	public void init() throws Exception {
		ZuliaWorkPool zuliaWorkPool = restNodeExtension.getGrpcClient();
		{
			ClientIndexConfig indexConfig = new ClientIndexConfig();
			indexConfig.addDefaultSearchField("title");
			indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
			indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD).sort());
			indexConfig.addFieldConfig(FieldConfigBuilder.createInt("year").facet().sort());
			indexConfig.setIndexName("index1");
			indexConfig.setDisableCompression(true);
			indexConfig.setNumberOfShards(1);

			zuliaWorkPool.createIndex(indexConfig);
		}

		{
			ClientIndexConfig indexConfig = new ClientIndexConfig();
			indexConfig.addDefaultSearchField("title");
			indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
			indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
			indexConfig.setIndexName("index2");
			indexConfig.setDisableCompression(true);
			indexConfig.setNumberOfShards(1);

			zuliaWorkPool.createIndex(indexConfig);
		}

		{
			Store store = new Store("123", "index1");
			store.setResultDocument(new Document("id", "123").append("title", "test").append("notIndexed", "some value").append("year", 2022));
			zuliaWorkPool.store(store);
		}

		{
			Store store = new Store("456", "index1");
			store.setResultDocument(new Document("id", "456").append("title", "some value").append("notIndexed", "the best value").append("year", 2022));
			zuliaWorkPool.store(store);
		}

		{
			Store store = new Store("789", "index1");
			store.setResultDocument(
					new Document("id", "789").append("title", "a totally different place and time").append("notIndexed", "random stuff").append("year", 2021));
			zuliaWorkPool.store(store);
		}

	}

	@Test
	@Order(2)
	public void indexesTest() {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		IndexesResponseDTO indexes = restClient.getIndexes();
		Assertions.assertEquals(2, indexes.getIndexes().size());
	}

	@Test
	@Order(3)
	public void fetchMissingTest() {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		Document found = restClient.fetchRecord("index1", "123", true);
		Assertions.assertEquals("test", found.getString("title"));

		RuntimeException notFound = Assertions.assertThrows(RuntimeException.class, () -> restClient.fetchRecord("index1", "does-not-exist", false));
		Assertions.assertEquals("404", notFound.getMessage(), "missing document must be a 404, not an empty document");
	}

	@Test
	@Order(3)
	public void indexTest() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		RestIndexSettingsResponse restIndexSettingsResponse = restClient.getIndex("index1");
		Assertions.assertEquals(3, restIndexSettingsResponse.getIndexSettings().getFieldConfigList().size());
		Assertions.assertEquals("id", restIndexSettingsResponse.getIndexSettings().getFieldConfigList().get(0).getStoredFieldName());
		Assertions.assertEquals("title", restIndexSettingsResponse.getIndexSettings().getFieldConfigList().get(1).getStoredFieldName());
		Assertions.assertEquals("year", restIndexSettingsResponse.getIndexSettings().getFieldConfigList().get(2).getStoredFieldName());
	}

	@Test
	@Order(4)
	public void nodesTest() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		NodesResponseDTO nodesResponseDTO = restClient.getNodes(true);
		List<NodeDTO> members = nodesResponseDTO.getMembers();
		Assertions.assertEquals(1, members.size());
		NodeDTO member = members.getFirst();
		Assertions.assertEquals(TestHelper.servicePort(0), member.getServicePort());
		Assertions.assertEquals(TestHelper.restPort(0), member.getRestPort());
		Assertions.assertEquals("localhost", member.getServerAddress());

		List<IndexMappingDTO> memberIndexMappings = member.getIndexMappings();
		Assertions.assertEquals(2, memberIndexMappings.size());
		Assertions.assertEquals("index1", memberIndexMappings.getFirst().getName());

	}

	@Test
	@Order(5)
	public void fieldsTest() {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		FieldsDTO fields = restClient.getFields("index1", true);

		Assertions.assertEquals(2, fields.getFields().size());
		Assertions.assertTrue(fields.getFields().contains("title"));
		Assertions.assertTrue(fields.getFields().contains("id"));

		fields = restClient.getFields("index2", true);

		Assertions.assertEquals(0, fields.getFields().size());

	}

	@Test
	@Order(5)
	public void fetchTest() {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		Document document = restClient.fetchRecord("index1", "123", true);
		Assertions.assertEquals("test", document.getString("title"));
		Assertions.assertEquals("some value", document.getString("notIndexed"));
	}

	@Test
	@Order(5)
	public void statTest() throws InvalidProtocolBufferException {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		NodeStats statsDTO = restClient.getStats();
		Assertions.assertEquals(ZuliaVersion.getVersion(), statsDTO.getZuliaVersion());

		File dataDir = new File(TestHelper.dataPath(), "node0");
		Assertions.assertEquals(dataDir.getTotalSpace() / (1024.0 * 1024 * 1024), statsDTO.getTotalDataDirSpaceGB(), 0.001);
		Assertions.assertEquals(statsDTO.getTotalDataDirSpaceGB(), statsDTO.getFreeDataDirSpaceGB() + statsDTO.getUsedDataDirSpaceGB(), 0.001);
	}

	@Test
	@Order(6)
	public void termTest() {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		TermsResponseDTO termsResponseDTO = restClient.getTerms("index1", "title", true);
		Assertions.assertEquals(7, termsResponseDTO.getTerms().size());
		Assertions.assertEquals("different", termsResponseDTO.getTerms().get(0).term());
		Assertions.assertEquals("place", termsResponseDTO.getTerms().get(1).term());
		Assertions.assertEquals("some", termsResponseDTO.getTerms().get(2).term());
		Assertions.assertEquals("test", termsResponseDTO.getTerms().get(3).term());
		Assertions.assertEquals("time", termsResponseDTO.getTerms().get(4).term());
		Assertions.assertEquals("totally", termsResponseDTO.getTerms().get(5).term());
		Assertions.assertEquals("value", termsResponseDTO.getTerms().get(6).term());

		termsResponseDTO = restClient.getTerms("index1", "title", new TermsRESTOptions().setAmount(1), true);
		Assertions.assertEquals(1, termsResponseDTO.getTerms().size());
		Assertions.assertEquals("different", termsResponseDTO.getTerms().getFirst().term());

		termsResponseDTO = restClient.getTerms("index1", "title", new TermsRESTOptions().setAmount(1).setStartTerm("t"), true);
		Assertions.assertEquals(1, termsResponseDTO.getTerms().size());
		Assertions.assertEquals("test", termsResponseDTO.getTerms().getFirst().term());

		termsResponseDTO = restClient.getTerms("index1", "title", new TermsRESTOptions().setTermFilter("test"), true);
		Assertions.assertEquals(6, termsResponseDTO.getTerms().size());
		Assertions.assertEquals("different", termsResponseDTO.getTerms().get(0).term());
		Assertions.assertEquals("place", termsResponseDTO.getTerms().get(1).term());
		Assertions.assertEquals("some", termsResponseDTO.getTerms().get(2).term());
		Assertions.assertEquals("time", termsResponseDTO.getTerms().get(3).term());
		Assertions.assertEquals("totally", termsResponseDTO.getTerms().get(4).term());
		Assertions.assertEquals("value", termsResponseDTO.getTerms().get(5).term());

	}

	@Test
	@Order(6)
	public void filesTest() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();

		byte[] fileBytes = "some text".getBytes(StandardCharsets.UTF_8);
		byte[] fileBytes2 = "some other longer text".getBytes(StandardCharsets.UTF_8);
		byte[] fileBytes3 = "even better text".getBytes(StandardCharsets.UTF_8);
		restClient.storeAssociated("index1", "123", "test.txt", null, fileBytes);
		restClient.storeAssociated("index1", "123", "test2.txt", new Document("aKey", "aValue"), fileBytes2);
		restClient.storeAssociated("index1", "456", "t.txt", null, fileBytes3);

		List<String> filenames;
		filenames = restClient.fetchAssociatedFilenamesForId("index1", "123");
		Assertions.assertEquals(2, filenames.size());
		Assertions.assertTrue(filenames.contains("test.txt"));
		Assertions.assertTrue(filenames.contains("test2.txt"));

		filenames = restClient.fetchAssociatedFilenamesForId("index1", "456");
		Assertions.assertEquals(1, filenames.size());
		Assertions.assertTrue(filenames.contains("t.txt"));

		{
			ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
			restClient.fetchAssociated("index1", "123", "test.txt", byteArrayOutputStream);
			byteArrayOutputStream.close();

			Assertions.assertArrayEquals(fileBytes, byteArrayOutputStream.toByteArray());
		}

		{
			ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
			restClient.fetchAssociated("index1", "123", "test2.txt", byteArrayOutputStream);
			byteArrayOutputStream.close();

			Assertions.assertArrayEquals(fileBytes2, byteArrayOutputStream.toByteArray());
		}

		Document metadata = restClient.fetchAssociatedMetadata("index1", "123", "test.txt");
		Assertions.assertEquals(0, metadata.size());

		Document metadata2 = restClient.fetchAssociatedMetadata("index1", "123", "test2.txt");
		Assertions.assertEquals(1, metadata2.size());
		Assertions.assertEquals("aValue", metadata2.getString("aKey"));

		ByteArrayOutputStream zipBytes = new ByteArrayOutputStream();
		restClient.fetchAssociatedBundle("index1", "123", zipBytes);

		boolean[] piecesFound = new boolean[5];
		try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(zipBytes.toByteArray()))) {
			ZipEntry ze;
			while ((ze = zis.getNextEntry()) != null) {
				var b = zis.readAllBytes();

				switch (ze.getName()) {
					case "test.txt/" -> piecesFound[0] = true;

					// dir
					case "test2.txt/" -> piecesFound[1] = true;

					// dir
					case "test.txt/test.txt" -> {
						piecesFound[2] = true;
						Assertions.assertArrayEquals(fileBytes, b);
					}
					case "test2.txt/test2.txt" -> {
						piecesFound[3] = true;
						Assertions.assertArrayEquals(fileBytes2, b);
					}
					case "test2.txt/test2.txt_metadata.json" -> {
						piecesFound[4] = true;
						Assertions.assertEquals(new Document("aKey", "aValue"), Document.parse(new String(b)));
					}
					default -> throw new Exception("Unexpected file <" + ze.getName());
				}
			}
		}

		for (boolean b : piecesFound) {
			Assertions.assertTrue(b);
		}

		List<AssociatedMetadataDTO> associatedMetadataDTOs = restClient.fetchAssociatedForIndex("index1");
		Assertions.assertEquals(3, associatedMetadataDTOs.size());

		associatedMetadataDTOs = restClient.fetchAssociatedForIndex("index1", new Document("filename", "t.txt"));
		Assertions.assertEquals(1, associatedMetadataDTOs.size());

		//table scan in mongo
		associatedMetadataDTOs = restClient.fetchAssociatedForIndex("index1", new Document("metadata.aKey", "aValue"));
		Assertions.assertEquals(1, associatedMetadataDTOs.size());
		Assertions.assertEquals("test2.txt", associatedMetadataDTOs.getFirst().filename());
		Assertions.assertEquals("123", associatedMetadataDTOs.getFirst().uniqueId());
		Assertions.assertEquals(1, associatedMetadataDTOs.getFirst().meta().size());
		Assertions.assertEquals("aValue", associatedMetadataDTOs.getFirst().meta().getString("aKey"));

	}

	@Test
	@Order(6)
	public void associatedFilterTakesExactValuesOnly() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		restClient.storeAssociated("index1", "789", "exact.txt", new Document("year", 2024).append("tags", List.of("a", "b")), new byte[] { 1 });

		for (Document exact : List.of(new Document("metadata.year", 2024), new Document("metadata.tags", "a"),
				new Document("filename", "exact.txt").append("metadata.year", 2024))) {
			Assertions.assertEquals(List.of("exact.txt"),
					restClient.fetchAssociatedForIndex("index1", exact).stream().map(AssociatedMetadataDTO::filename).toList(), exact.toJson());
		}
		Assertions.assertEquals(List.of(), restClient.fetchAssociatedForIndex("index1", new Document("metadata.year", 1999)));

		List<String> refused = List.of("{\"$where\": \"true\"}", "{\"$or\": [{\"filename\": \"exact.txt\"}]}", "{\"filename\": {\"$ne\": \"\"}}",
				"{\"filename\": {\"$regex\": \".*\"}}", "{\"filename\": {\"$regex\": \".*\", \"$options\": \"\"}}", "{\"filename\": /.*/}");
		Assertions.assertAll(refused.stream().map(filter -> () -> {
			HttpResponse<String> response = get("/associated/index1/all?q=" + URLEncoder.encode(filter, StandardCharsets.UTF_8));
			Assertions.assertEquals(400, response.statusCode(), filter + " answered " + response.body());
			Assertions.assertTrue(response.body().contains("exact value"), response.body());
		}));

		restNodeExtension.getGrpcClient().delete(new DeleteAssociated("789", "index1", "exact.txt"));
	}

	@Test
	@Order(7)
	public void searchTest() throws Exception {

		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		SearchResultsDTO searchResultsDTO;

		searchResultsDTO = restClient.search(new SearchREST("index1").setRealtime(true));
		Assertions.assertEquals(3, searchResultsDTO.getTotalHits());

		searchResultsDTO = restClient.search(new SearchREST("index1"));
		Assertions.assertNull(searchResultsDTO.getResults());

		searchResultsDTO = restClient.search(new SearchREST("index1").setSort("title:1").setRows(1));
		Assertions.assertEquals("789", searchResultsDTO.getResults().getFirst().getId());

		searchResultsDTO = restClient.search(new SearchREST("index1").setSort("title:" + ZuliaRESTConstants.ASC).setRows(1));
		Assertions.assertEquals("789", searchResultsDTO.getResults().getFirst().getId());

		searchResultsDTO = restClient.search(new SearchREST("index1").setSort("title:-1").setRows(1));
		Assertions.assertEquals("123", searchResultsDTO.getResults().getFirst().getId());

		searchResultsDTO = restClient.search(new SearchREST("index1").setSort("title:" + ZuliaRESTConstants.DESC).setRows(1));
		Assertions.assertEquals("123", searchResultsDTO.getResults().getFirst().getId());

		searchResultsDTO = restClient.search(new SearchREST("index1").setRows(1));
		Assertions.assertEquals(1, searchResultsDTO.getResults().size());
		Assertions.assertEquals(1.0, searchResultsDTO.getResults().getFirst().getScore(), 0.001);

		searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("*:*"));
		Assertions.assertEquals(3, searchResultsDTO.getTotalHits());

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("title:value").setRows(1));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			Document doc = searchResultsDTO.getResults().getFirst().getDocument();
			Assertions.assertEquals("some value", doc.getString("title"));
			Assertions.assertEquals("the best value", doc.getString("notIndexed"));
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("title:value").setFields("title", "notIndexed").setRows(1));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			Document doc = searchResultsDTO.getResults().getFirst().getDocument();
			Assertions.assertEquals("some value", doc.getString("title"));
			Assertions.assertEquals("the best value", doc.getString("notIndexed"));
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("value").setQueryFields("title").setRows(1));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			Document doc = searchResultsDTO.getResults().getFirst().getDocument();
			Assertions.assertEquals("some value", doc.getString("title"));
			Assertions.assertEquals("the best value", doc.getString("notIndexed"));
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setFilterQueries("title:some", "title:value").setRows(1));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			Document doc = searchResultsDTO.getResults().getFirst().getDocument();
			Assertions.assertEquals("some value", doc.getString("title"));
			Assertions.assertEquals("the best value", doc.getString("notIndexed"));
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setFilterQueries("title:some", "title:other").setRows(1));
			Assertions.assertEquals(0, searchResultsDTO.getTotalHits());
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("title:value").setFields("title").setRows(1));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			Document doc = searchResultsDTO.getResults().getFirst().getDocument();
			Assertions.assertEquals("some value", doc.getString("title"));
			Assertions.assertNull(doc.getString("notIndexed"));
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setFacet("year"));
			Assertions.assertEquals(3, searchResultsDTO.getTotalHits());
			FacetsDTO firstFacetField = searchResultsDTO.getFacets().getFirst();
			FacetDTO topFacet = firstFacetField.values().getFirst();
			Assertions.assertEquals("2022", topFacet.facet());
			Assertions.assertEquals(2L, topFacet.count());
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setFacet("year").setDrillDowns("year:2021"));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			FacetsDTO firstFacetField = searchResultsDTO.getFacets().getFirst();
			FacetDTO topFacet = firstFacetField.values().getFirst();
			Assertions.assertEquals("2021", topFacet.facet());
			Assertions.assertEquals(1L, topFacet.count());
		}

		{
			searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("title:value").setHighlights("title").setRows(1));
			Assertions.assertEquals(1, searchResultsDTO.getTotalHits());
			ScoredResultDTO scoredResultDTO = searchResultsDTO.getResults().getFirst();
			HighlightDTO highlightDTO = scoredResultDTO.getHighlights().getFirst();
			Assertions.assertEquals("title", highlightDTO.field());
			Assertions.assertEquals("some <em>value</em>", highlightDTO.fragments().getFirst());
		}

		searchResultsDTO = restClient.search(new SearchREST("index1").setQuery("title:madeupthings"));
		Assertions.assertEquals(0, searchResultsDTO.getTotalHits());

	}

	@Test
	@Order(8)
	public void nodesWithoutIndexSettingsTest() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		MongoIndexService indexService = new MongoIndexService(MongoProvider.getMongoClient(), clusterName());

		// an index is a shard mapping without settings for a moment while it is created or deleted
		Node node = Node.newBuilder().setServerAddress("localhost").setServicePort(TestHelper.servicePort(0)).setRestPort(TestHelper.restPort(0)).build();
		ShardMapping shardMapping = ShardMapping.newBuilder().setShardNumber(0).setPrimaryNode(node).build();
		indexService.storeIndexShardMapping(IndexShardMapping.newBuilder().setIndexName("noSettings").setNumberOfShards(1).addShardMapping(shardMapping).build());
		try {
			NodesResponseDTO nodesResponseDTO = restClient.getNodes(false);
			List<IndexMappingDTO> indexMappings = nodesResponseDTO.getMembers().getFirst().getIndexMappings();
			Assertions.assertEquals(3, indexMappings.size());
			IndexMappingDTO noSettings = indexMappings.stream().filter(indexMapping -> indexMapping.getName().equals("noSettings")).findFirst().orElseThrow();
			Assertions.assertEquals(-1, noSettings.getIndexWeight());
		}
		finally {
			indexService.removeIndexShardMapping("noSettings");
		}
	}

	@Test
	@Order(9)
	public void fetchDoesNotReadAssociatedFilesTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = restNodeExtension.getGrpcClient();
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();

		Store store = new Store("fileDoc", "index2");
		store.setResultDocument(new Document("id", "fileDoc").append("title", "has a file"));
		zuliaWorkPool.store(store);
		restClient.storeAssociated("index2", "fileDoc", "file.txt", null, "file content".getBytes(StandardCharsets.UTF_8));

		// with the chunks gone the file content cannot be read, so the fetch only succeeds if it never asks for it
		MongoProvider.getMongoClient().getDatabase(clusterName() + "_index2_fs").getCollection("associatedFiles.chunks").deleteMany(new Document());

		Document document = restClient.fetchRecord("index2", "fileDoc", true);
		Assertions.assertEquals("has a file", document.getString("title"));
	}

	@Test
	@Order(10)
	public void drillDownWithoutValueTest() throws Exception {
		HttpResponse<String> response = get("/query?index=index1&facet=year&drillDown=year");
		Assertions.assertEquals(400, response.statusCode());
		Assertions.assertTrue(response.body().contains("Drill down <year> should be in the form field:value"), response.body());
	}

	@Test
	@Order(10)
	public void invalidCursorTest() throws Exception {
		HttpResponse<String> response = get("/query?index=index1&sort=id&rows=1&cursor=abc!");
		Assertions.assertEquals(400, response.statusCode());
		Assertions.assertTrue(response.body().contains("Invalid cursor <abc!>"), response.body());
	}

	@Test
	@Order(11)
	public void csvInit() throws Exception {
		ZuliaWorkPool zuliaWorkPool = restNodeExtension.getGrpcClient();

		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
		indexConfig.setIndexName("csvIndex");
		indexConfig.setNumberOfShards(1);
		zuliaWorkPool.createIndex(indexConfig);

		for (int i = 0; i < 10; i++) {
			Document document = new Document("id", "c" + i).append("title", "t" + i);
			if (i == 0) {
				document.append("authors", List.of("John Smith", "A,B", "say \"hi\"", "plain"));
				document.append("groups", List.of(List.of("say \"hi\"")));
			}
			if (i == 1) {
				// a null list element fails the row after its first columns are written
				document.append("tags", Arrays.asList("a", null));
			}
			Store store = new Store("c" + i, "csvIndex");
			store.setResultDocument(document);
			zuliaWorkPool.store(store);
		}

		SearchResultsDTO searchResultsDTO = restNodeExtension.getRESTClient().search(new SearchREST("csvIndex").setRealtime(true));
		Assertions.assertEquals(10, searchResultsDTO.getTotalHits());
	}

	@Test
	@Order(12)
	public void csvListFieldTest() throws Exception {
		HttpResponse<String> response = get("/query/csv?index=csvIndex&q=id:c0&rows=1&fl=id&fl=authors&fl=groups");
		Assertions.assertEquals(200, response.statusCode());
		Assertions.assertEquals("id,authors,groups\nc0,\"John Smith;A,B;say \"\"hi\"\";plain\",\"[say \"\"hi\"\"]\"\n", response.body());
	}

	@Test
	@Order(12)
	public void csvFailedRowTest() throws Exception {
		HttpResponse<String> response = get("/query/csv?index=csvIndex&sort=id&rows=3&fl=id&fl=tags&fl=title");
		Assertions.assertEquals(200, response.statusCode());
		Assertions.assertEquals("id,tags,title\nc0,,t0\nc2,,t2\n", response.body());
	}

	@Test
	@Order(12)
	public void csvBatchWithStartTest() throws Exception {
		HttpResponse<String> response = get("/query/csv?index=csvIndex&sort=id&fl=id&batch=true&batchSize=3&start=2");
		Assertions.assertEquals(200, response.statusCode());
		Assertions.assertEquals("id\nc2\nc3\nc4\nc5\nc6\nc7\nc8\nc9\n", response.body());
	}

	@Test
	@Order(12)
	public void csvBatchWithoutFetchTest() throws Exception {
		HttpResponse<String> response = get("/query/csv?index=csvIndex&fl=id&batch=true&fetch=false");
		Assertions.assertEquals(400, response.statusCode());
		Assertions.assertTrue(response.body().contains("fetch=false"), response.body());
	}

	@Test
	@Order(13)
	public void scoreSortCursorTest() throws Exception {
		ZuliaWorkPool zuliaWorkPool = restNodeExtension.getGrpcClient();
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();

		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD).sort());
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
		indexConfig.setIndexName("scoreIndex");
		indexConfig.setNumberOfShards(3);
		zuliaWorkPool.createIndex(indexConfig);

		int documentCount = 40;
		for (int i = 0; i < documentCount; i++) {
			String title = "cat ".repeat(i % 5 + 1) + "dog ".repeat(i % 7);
			Store store = new Store("s" + i, "scoreIndex");
			store.setResultDocument(new Document("id", "s" + i).append("title", title.trim()));
			zuliaWorkPool.store(store);
		}

		Set<String> ids = new HashSet<>();
		List<Float> scores = new ArrayList<>();
		String cursor = "0";
		for (int page = 0; page <= documentCount; page++) {
			SearchREST search = new SearchREST("scoreIndex").setQuery("title:cat").setSort("zuliaScore:DESC", "id").setRows(4).setCursor(cursor)
					.setRealtime(true);
			SearchResultsDTO searchResultsDTO = restClient.search(search);
			Assertions.assertEquals(documentCount, searchResultsDTO.getTotalHits());
			if (searchResultsDTO.getResults() == null) {
				break;
			}
			for (ScoredResultDTO result : searchResultsDTO.getResults()) {
				Assertions.assertTrue(ids.add(result.getId()), "Document " + result.getId() + " returned twice");
				scores.add(result.getScore());
			}
			cursor = searchResultsDTO.getCursor();
		}

		Assertions.assertEquals(documentCount, ids.size());
		Assertions.assertEquals(scores.stream().sorted(Comparator.reverseOrder()).toList(), scores);
	}

	private static String clusterName() {
		return TestHelper.getZuliaNodes().getFirst().getZuliaConfig().getClusterName();
	}

	private static HttpResponse<String> get(String pathAndQuery) throws Exception {
		try (HttpClient httpClient = HttpClient.newHttpClient()) {
			HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + TestHelper.restPort(0) + pathAndQuery)).build();
			return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
		}
	}

}
