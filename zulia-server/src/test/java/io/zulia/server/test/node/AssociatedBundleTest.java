package io.zulia.server.test.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.rest.ZuliaRESTClient;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.server.test.node.shared.RestNodeExtension;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * The bundle endpoint streams a ZIP while the server is still writing it. A bundle must arrive whole however the response is
 * read, both when it fits one read and when it takes many.
 */
public class AssociatedBundleTest {

	private static final String INDEX = "bundleIndex";

	@RegisterExtension
	static final RestNodeExtension restNodeExtension = new RestNodeExtension(1);

	@BeforeAll
	public static void createIndex() throws Exception {
		ClientIndexConfig indexConfig = new ClientIndexConfig();
		indexConfig.addDefaultSearchField("title");
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("id").indexAs(DefaultAnalyzers.LC_KEYWORD));
		indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
		indexConfig.setIndexName(INDEX);
		indexConfig.setNumberOfShards(1);
		restNodeExtension.getGrpcClient().createIndex(indexConfig);
	}

	@Test
	public void smallBundleArrivesWholeEveryTime() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		byte[] first = "some text".getBytes();
		byte[] second = "some other longer text".getBytes();
		restClient.storeAssociated(INDEX, "small", "test.txt", null, first);
		restClient.storeAssociated(INDEX, "small", "test2.txt", new Document("aKey", "aValue"), second);

		for (int attempt = 0; attempt < 300; attempt++) {
			Map<String, byte[]> entries = fetchBundle(restClient, "small");
			Assertions.assertArrayEquals(first, entries.get("test.txt/test.txt"), "test.txt on attempt " + attempt);
			Assertions.assertArrayEquals(second, entries.get("test2.txt/test2.txt"), "test2.txt on attempt " + attempt);
			Assertions.assertEquals(new Document("aKey", "aValue"), Document.parse(new String(entries.get("test2.txt/test2.txt_metadata.json"))),
					"metadata on attempt " + attempt);
		}
	}

	@Test
	public void largeBundleArrivesWhole() throws Exception {
		ZuliaRESTClient restClient = restNodeExtension.getRESTClient();
		// random bytes do not compress, so the ZIP is a few megabytes and takes many reads
		byte[] first = new byte[2 * 1024 * 1024];
		byte[] second = new byte[1024 * 1024];
		Random random = new Random(7);
		random.nextBytes(first);
		random.nextBytes(second);
		restClient.storeAssociated(INDEX, "large", "first.bin", null, first);
		restClient.storeAssociated(INDEX, "large", "second.bin", new Document("aKey", "aValue"), second);

		for (int attempt = 0; attempt < 10; attempt++) {
			Map<String, byte[]> entries = fetchBundle(restClient, "large");
			Assertions.assertArrayEquals(first, entries.get("first.bin/first.bin"), "first.bin on attempt " + attempt);
			Assertions.assertArrayEquals(second, entries.get("second.bin/second.bin"), "second.bin on attempt " + attempt);
		}
	}

	private static Map<String, byte[]> fetchBundle(ZuliaRESTClient restClient, String uniqueId) throws Exception {
		ByteArrayOutputStream zipBytes = new ByteArrayOutputStream();
		restClient.fetchAssociatedBundle(INDEX, uniqueId, zipBytes);
		Map<String, byte[]> entries = new HashMap<>();
		try (ZipInputStream zis = new ZipInputStream(new ByteArrayInputStream(zipBytes.toByteArray()))) {
			ZipEntry entry;
			while ((entry = zis.getNextEntry()) != null) {
				entries.put(entry.getName(), zis.readAllBytes());
			}
		}
		return entries;
	}
}
