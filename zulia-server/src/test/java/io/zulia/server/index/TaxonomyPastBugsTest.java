package io.zulia.server.index;

import io.zulia.client.config.ClientIndexConfig;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.server.analysis.ZuliaPerFieldAnalyzer;
import io.zulia.server.config.ServerIndexConfig;
import io.zulia.server.index.cache.ZuliaTaxonomyWriterCache;
import io.zulia.server.search.aggregation.AggregationSettings;
import io.zulia.util.ZuliaUtil;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriterConfig.OpenMode;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Taxonomy bugs that were fixed in 2026 and had no test of their own.
 */
public class TaxonomyPastBugsTest {

	/**
	 * The cache said it had room, so Lucene filled it once and took every later miss for a new category. Fixed in 0a028597.
	 */
	@Test
	public void categoriesThatDoNotFitTheCacheAreFoundAfterReopen() throws Exception {
		int values = 2_000;
		try (Directory directory = new ByteBuffersDirectory()) {
			try (var writer = open(directory, 64)) {
				addAll(writer, values);
			}
			try (var writer = open(directory, 64)) {
				int size = writer.getSize();
				addAll(writer, values);
				assertEquals(size, writer.getSize(), "no category may be added again");
			}
		}
	}

	/**
	 * No refresh had happened before the first eviction, so the evicted category got a second ordinal. Fixed in 581973a9 and 24e35f46.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	public void firstEvictedCategoryKeepsItsOrdinal(boolean reopened) throws Exception {
		for (int cached = 0; cached <= 40; cached++) {
			try (Directory directory = new ByteBuffersDirectory()) {
				if (reopened) {
					try (var writer = open(directory, cached)) {
						writer.addCategory(new FacetLabel("author", "old"));
					}
				}
				try (var writer = open(directory, cached)) {
					int[] ordinals = new int[100];
					for (int i = 0; i < ordinals.length; i++) {
						ordinals[i] = writer.addCategory(new FacetLabel("author", "a" + i));
						for (int earlier = 0; earlier <= i; earlier++) {
							assertEquals(ordinals[earlier], writer.addCategory(new FacetLabel("author", "a" + earlier)),
									"author a" + earlier + ", cache of " + cached);
						}
					}
				}
			}
		}
	}

	/**
	 * Every eviction reopened the reader, which writes a segment each time and made indexing slow. Fixed in 611c04f2.
	 */
	@Test
	public void newCategoriesDoNotRefreshTheReaderEachTime() throws Exception {
		AtomicInteger segments = new AtomicInteger();
		try (Directory directory = new FilterDirectory(new ByteBuffersDirectory()) {
			@Override
			public IndexOutput createOutput(String name, IOContext context) throws IOException {
				if (name.endsWith(".si")) {
					segments.incrementAndGet();
				}
				return super.createOutput(name, context);
			}
		}; var writer = open(directory, 1_024)) {
			for (int i = 0; i < 100_000; i++) {
				writer.addCategory(new FacetLabel("author", "a" + i));
				// A few values recur on most documents
				writer.addCategory(new FacetLabel("author", "a" + i % 50));
			}
		}
		assertTrue(segments.get() < 100, segments + " segments were written for 100,000 new categories, expected fewer than 100");
	}

	/**
	 * One failed taxonomy commit left the shard unable to commit ever again. Fixed in d9777ff1.
	 */
	@Test
	public void shardCommitsAgainAfterFailedTaxonomyCommit(@TempDir Path path) throws Exception {
		Path taxonomy = path.resolve("taxonomy");
		ShardWriteManager shard = openShard(path);
		index(shard, 0, 50);
		shard.commit();
		index(shard, 50, 100);
		// Writes the new values to a segment, so only the commit itself fails
		shard.createShardReader().close();

		Path unmounted = path.resolve("unmounted");
		Files.move(taxonomy, unmounted);
		assertThrows(IOException.class, shard::commit);
		assertCommitted(path.resolve("index"), unmounted, 50);
		Files.move(unmounted, taxonomy);

		index(shard, 100, 150);
		shard.commit();
		assertCommitted(path.resolve("index"), taxonomy, 150);
		shard.close();
	}

	private static void assertCommitted(Path index, Path taxonomy, int documents) throws IOException {
		try (Directory indexDirectory = FSDirectory.open(index);
				Directory taxonomyDirectory = FSDirectory.open(taxonomy);
				var reader = DirectoryReader.open(indexDirectory);
				var taxonomyReader = new DirectoryTaxonomyReader(taxonomyDirectory)) {
			assertEquals(documents, reader.numDocs(), "committed documents");
			assertEquals(documents + 2, taxonomyReader.getSize(), "the root, the dimension and one ordinal per value");
			for (int i = 0; i < documents; i++) {
				assertEquals(i + 2, taxonomyReader.getOrdinal(new FacetLabel("author", "author" + i)), "ordinal of author" + i);
			}
		}
	}

	private static SnapshotDirectoryTaxonomyWriter open(Directory directory, int cached) throws IOException {
		return SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE_OR_APPEND, new ZuliaTaxonomyWriterCache(cached));
	}

	private static void addAll(SnapshotDirectoryTaxonomyWriter writer, int values) throws IOException {
		for (int i = 0; i < values; i++) {
			writer.addCategory(new FacetLabel("author", "a" + i));
		}
	}

	private static ShardWriteManager openShard(Path path) throws IOException {
		ClientIndexConfig config = new ClientIndexConfig();
		config.setIndexName("taxonomyPastBugs");
		config.addFieldConfig(FieldConfigBuilder.createString("author").indexAs("keyword").facet());
		ServerIndexConfig serverIndexConfig = new ServerIndexConfig(config.getIndexSettings());
		return new ShardWriteManager(0, path.resolve("index"), path.resolve("taxonomy"), serverIndexConfig, new ZuliaPerFieldAnalyzer(serverIndexConfig),
				new AggregationSettings(0, 0));
	}

	private static void index(ShardWriteManager shard, int from, int to) throws Exception {
		for (int i = from; i < to; i++) {
			Document document = new Document("id", String.valueOf(i)).append("author", "author" + i);
			shard.indexDocument(String.valueOf(i), 0L, new DocumentContainer(ZuliaUtil.mongoDocumentToByteArray(document)),
					new DocumentContainer((byte[]) null));
		}
	}
}
