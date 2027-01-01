package io.zulia.server.index;

import io.zulia.client.config.ClientIndexConfig;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.server.analysis.ZuliaPerFieldAnalyzer;
import io.zulia.server.config.ServerIndexConfig;
import io.zulia.server.search.aggregation.AggregationSettings;
import io.zulia.util.ZuliaUtil;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyReader;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyWriter;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A shard whose taxonomy failed to close or open must load again in the same process, on the files the failure left behind.
 */
public class ShardTaxonomyFailureTest {

	private static final int COMMITTED = 50;

	@TempDir
	private Path path;
	private Path taxonomy;

	@BeforeEach
	public void createCommittedShard() throws Exception {
		taxonomy = path.resolve("taxonomy");
		ShardWriteManager shard = openShard();
		index(shard, 0, COMMITTED);
		shard.commit();
		shard.close();
	}

	@Test
	public void loadsAgainAfterFailedClose() throws Exception {
		ShardWriteManager shard = openShard();
		index(shard, COMMITTED, 2 * COMMITTED);
		// Writes the new values to a segment, so the close only has the commit left to do
		shard.createShardReader().close();

		Path unmounted = path.resolve("unmounted");
		Files.move(taxonomy, unmounted);
		assertThrows(IOException.class, shard::close);
		Files.move(unmounted, taxonomy);

		assertLoads();
	}

	/**
	 * Lucene reads the epoch after it took the write lock.
	 */
	@Test
	public void loadsAgainAfterFailedOpen() throws Exception {
		setTaxonomyEpoch("damaged");
		assertThrows(NumberFormatException.class, this::openShard);
		setTaxonomyEpoch("1");

		assertLoads();
	}

	private void assertLoads() throws Exception {
		ShardWriteManager shard = openShard();
		try (ShardReader reader = shard.createShardReader()) {
			assertEquals(COMMITTED, reader.numDocs(), "documents of the last commit");
		}
		index(shard, COMMITTED, 2 * COMMITTED);
		shard.commit();
		shard.close();

		try (Directory directory = FSDirectory.open(taxonomy); var reader = new DirectoryTaxonomyReader(directory)) {
			assertEquals(2 * COMMITTED + 2, reader.getSize(), "the root, the dimension and one ordinal per value");
			for (int i = 0; i < 2 * COMMITTED; i++) {
				assertEquals(i + 2, reader.getOrdinal(new FacetLabel("author", "author" + i)), "ordinal of author" + i);
			}
		}
	}

	private ShardWriteManager openShard() throws IOException {
		ClientIndexConfig config = new ClientIndexConfig();
		config.setIndexName("taxonomyFailure");
		config.addFieldConfig(FieldConfigBuilder.createString("author").indexAs("keyword").facet());
		ServerIndexConfig serverIndexConfig = new ServerIndexConfig(config.getIndexSettings());
		return new ShardWriteManager(0, path.resolve("index"), taxonomy, serverIndexConfig, new ZuliaPerFieldAnalyzer(serverIndexConfig),
				new AggregationSettings(0, 0));
	}

	private static void index(ShardWriteManager shard, int from, int to) throws Exception {
		for (int i = from; i < to; i++) {
			Document document = new Document("id", String.valueOf(i)).append("author", "author" + i);
			shard.indexDocument(String.valueOf(i), 0L, new DocumentContainer(ZuliaUtil.mongoDocumentToByteArray(document)),
					new DocumentContainer((byte[]) null));
		}
	}

	private void setTaxonomyEpoch(String epoch) throws IOException {
		try (Directory directory = FSDirectory.open(taxonomy);
				IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
			writer.setLiveCommitData(Map.of(DirectoryTaxonomyWriter.INDEX_EPOCH, epoch).entrySet());
		}
	}
}
