package io.zulia.server.index;

import io.zulia.server.index.cache.ZuliaTaxonomyWriterCache;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.facet.taxonomy.TaxonomyReader;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyReader;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyWriter;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriterConfig.OpenMode;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A category that is not cached must get the ordinal it already has, whatever refreshes, commits and merges happened since. The
 * plain Lucene writer is the reference.
 */
public class TaxonomyLookupTest {

	private static final int CACHE_SIZE = 32;

	@Test
	public void sameOrdinalsAsLucene() throws Exception {
		for (long seed = 1; seed <= 8; seed++) {
			Random random = new Random(seed);
			int mostSegments = 0;
			try (Directory expectedDirectory = new ByteBuffersDirectory(); Directory actualDirectory = new ByteBuffersDirectory()) {
				// The second round opens a taxonomy that already has categories
				for (int round = 0; round < 2; round++) {
					try (var expected = new DirectoryTaxonomyWriter(expectedDirectory, OpenMode.CREATE_OR_APPEND);
							var actual = SnapshotDirectoryTaxonomyWriter.open("test:s0", actualDirectory, OpenMode.CREATE_OR_APPEND,
									new ZuliaTaxonomyWriterCache(CACHE_SIZE))) {
						for (int i = 0; i < 30_000; i++) {
							FacetLabel label = randomLabel(random);
							int ordinal = actual.addCategory(label);
							assertEquals(expected.addCategory(label), ordinal, () -> "ordinal of " + label);
							assertEquals(expected.getParent(ordinal), actual.getParent(ordinal), () -> "parent of " + label);
							if (random.nextInt(700) == 0) {
								actual.commit();
								try (DirectoryReader reader = DirectoryReader.open(actualDirectory)) {
									mostSegments = Math.max(mostSegments, reader.leaves().size());
								}
							}
						}
						assertEquals(expected.getSize(), actual.getSize(), "categories in the taxonomy, seed " + seed);
					}
				}
			}
			assertTrue(mostSegments > 3, "the taxonomy had at most " + mostSegments + " segments, expected more than 3 so lookups cross segments");
		}
	}

	@Test
	public void oneOrdinalPerCategoryAcrossThreads() throws Exception {
		Map<FacetLabel, Integer> ordinals = new ConcurrentHashMap<>();
		try (Directory directory = new ByteBuffersDirectory();
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(1024));
				var threads = Executors.newFixedThreadPool(8)) {
			List<Future<?>> running = new ArrayList<>();
			for (int thread = 0; thread < 8; thread++) {
				Random random = new Random(thread);
				running.add(threads.submit(() -> {
					for (int i = 0; i < 50_000; i++) {
						FacetLabel label = randomLabel(random);
						int ordinal = writer.addCategory(label);
						Integer earlier = ordinals.putIfAbsent(label, ordinal);
						if (earlier != null) {
							assertEquals(earlier, ordinal, () -> "ordinal of " + label);
						}
					}
					return null;
				}));
			}
			for (Future<?> future : running) {
				future.get();
			}
			writer.commit();
			try (TaxonomyReader reader = new DirectoryTaxonomyReader(directory)) {
				for (Map.Entry<FacetLabel, Integer> entry : ordinals.entrySet()) {
					assertEquals(entry.getValue(), reader.getOrdinal(entry.getKey()), () -> "stored ordinal of " + entry.getKey());
				}
			}
		}
	}

	@Test
	public void replacedTaxonomyIsUsed() throws IOException {
		try (Directory replacement = new ByteBuffersDirectory(); Directory directory = new ByteBuffersDirectory()) {
			Map<FacetLabel, Integer> expected = new HashMap<>();
			try (var writer = new DirectoryTaxonomyWriter(replacement, OpenMode.CREATE)) {
				for (int i = 500; i > 0; i--) {
					FacetLabel label = new FacetLabel("author", "a" + i);
					expected.put(label, writer.addCategory(label));
				}
			}
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(CACHE_SIZE))) {
				for (int i = 1; i <= 1000; i++) {
					writer.addCategory(new FacetLabel("author", "a" + i));
				}
				// Finds an evicted category, so the lookup has a current reader that the replacement must throw away
				writer.addCategory(new FacetLabel("author", "a1"));
				writer.replaceTaxonomy(replacement);
				for (Map.Entry<FacetLabel, Integer> entry : expected.entrySet()) {
					assertEquals(entry.getValue(), writer.addCategory(entry.getKey()), () -> "ordinal of " + entry.getKey());
				}
			}
		}
	}

	/**
	 * Lucene writes half of a surrogate pair as the replacement character, so labels that differ in Java can be one stored value.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	public void labelsStoredAsTheSameTermShareAnOrdinal(boolean commitBetween) throws Exception {
		FacetLabel first = new FacetLabel("author", "a\uD800");
		FacetLabel second = new FacetLabel("author", "a\uFFFD");
		try (Directory directory = new ByteBuffersDirectory();
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16))) {
			// Gives the lookup a reader, as any shard that has seen a few values has
			writer.addCategory(new FacetLabel("author", "other"));
			writer.addCategory(new FacetLabel("author", "another"));
			int ordinal = writer.addCategory(first);
			if (commitBetween) {
				writer.commit();
			}
			assertEquals(ordinal, writer.addCategory(second), "both labels are stored as the same term");
		}
	}

	/**
	 * A few categories recur all the time and most are rare. Some are hierarchical.
	 */
	private static FacetLabel randomLabel(Random random) {
		String dimension = "dimension" + random.nextInt(4);
		int value = (int) Math.min(200_000, Math.pow(random.nextDouble(), -1.6));
		return random.nextInt(5) == 0 ? new FacetLabel(dimension, "parent" + value % 90, "child" + value) : new FacetLabel(dimension, "value" + value);
	}
}
