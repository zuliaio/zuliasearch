package io.zulia.server.index;

import io.zulia.server.index.cache.ZuliaTaxonomyWriterCache;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyReader;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyWriter;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexWriterConfig.OpenMode;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.ThreadInterruptedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A category must keep one ordinal whatever the cache forgets, whichever threads run and whatever fails. A second ordinal splits the
 * facet count of a value and nothing repairs it short of a reindex.
 */
@Timeout(300)
public class TaxonomyConcurrencyTest {

	/**
	 * Forgets entries at random moments, which stands in for every order in which evictions and lookups can interleave.
	 */
	private static final class ForgetfulCache extends ZuliaTaxonomyWriterCache {

		private final Random random;
		private final double forget;

		private ForgetfulCache(long seed, double forget) {
			super(1024);
			this.random = new Random(seed);
			this.forget = forget;
		}

		@Override
		public int get(FacetLabel categoryPath) {
			return random.nextDouble() < forget ? -1 : super.get(categoryPath);
		}
	}

	@Test
	public void ordinalsDoNotDependOnTheCache() throws Exception {
		for (double forget : new double[] { 0.01, 0.5, 1 }) {
			try (Directory directory = new ByteBuffersDirectory();
					var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ForgetfulCache(7, forget))) {
				Map<FacetLabel, Integer> ordinals = new HashMap<>();
				SplittableRandom random = new SplittableRandom(11);
				for (int i = 0; i < 20_000; i++) {
					FacetLabel label = randomLabel(random, i / 4 + 1);
					int ordinal = writer.addCategory(label);
					Integer earlier = ordinals.putIfAbsent(label, ordinal);
					assertEquals(earlier != null ? earlier : ordinal, ordinal, () -> "ordinal of " + label + " with a cache that forgets " + forget);
				}
				assertNoDuplicates(writer);
			}
		}
	}

	/**
	 * Far more new categories than the lookup tracks between refreshes, with no lookup in between that would refresh the reader.
	 */
	@Test
	public void manyNewCategoriesBetweenLookups() throws Exception {
		try (Directory directory = new ByteBuffersDirectory();
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16))) {
			int[] ordinals = new int[50_000];
			for (int i = 0; i < ordinals.length; i++) {
				ordinals[i] = writer.addCategory(new FacetLabel("author", "a" + i));
			}
			for (int i = 0; i < ordinals.length; i++) {
				FacetLabel label = new FacetLabel("author", "a" + i);
				assertEquals(ordinals[i], writer.addCategory(label), () -> "ordinal of " + label);
			}
		}
	}

	/**
	 * Other threads read the cache without the lock, so an ordinal may only appear there once its category is stored.
	 */
	@Test
	public void cachedOrdinalsAreAlreadyStored() throws Exception {
		AtomicReference<SnapshotDirectoryTaxonomyWriter> open = new AtomicReference<>();
		AtomicInteger checked = new AtomicInteger();
		var cache = new ZuliaTaxonomyWriterCache(64) {
			@Override
			public boolean put(FacetLabel categoryPath, int ordinal) {
				var writer = open.get();
				if (writer != null) {
					try {
						// Fails for an ordinal the writer does not have yet
						assertTrue(writer.getParent(ordinal) >= 0, () -> "parent of " + categoryPath);
					}
					catch (IOException e) {
						throw new UncheckedIOException(e);
					}
					checked.incrementAndGet();
				}
				return super.put(categoryPath, ordinal);
			}
		};
		try (Directory directory = new ByteBuffersDirectory();
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, cache)) {
			open.set(writer);
			for (int i = 0; i < 1_000; i++) {
				writer.addCategory(new FacetLabel("hierarchy", "parent" + i % 90, "child" + i));
			}
			assertTrue(checked.get() > 1_000, "only " + checked.get() + " cached ordinals were checked, expected more than 1000");
		}
	}

	/**
	 * Threads that only read the cache take part in its evictions, so they must not be able to hide one from the writer.
	 */
	@Test
	public void cacheReadersDoNotDisturbTheWriter() throws Exception {
		try (Directory directory = new ByteBuffersDirectory();
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(64))) {
			List<FacetLabel> hot = new ArrayList<>();
			for (int i = 0; i < 48; i++) {
				FacetLabel label = new FacetLabel("author", "hot" + i);
				hot.add(label);
				writer.addCategory(label);
			}
			AtomicBoolean done = new AtomicBoolean();
			List<Callable<Void>> tasks = new ArrayList<>();
			for (int reader = 0; reader < 8; reader++) {
				SplittableRandom random = new SplittableRandom(reader);
				tasks.add(() -> {
					while (!done.get()) {
						writer.addCategory(hot.get(random.nextInt(hot.size())));
					}
					return null;
				});
			}
			tasks.add(() -> {
				try {
					int[] ordinals = new int[40_000];
					for (int i = 0; i < ordinals.length; i++) {
						ordinals[i] = writer.addCategory(new FacetLabel("author", "new" + i));
						for (int recent = Math.max(0, i - 7); recent < i; recent++) {
							FacetLabel label = new FacetLabel("author", "new" + recent);
							assertEquals(ordinals[recent], writer.addCategory(label), () -> "ordinal of " + label);
						}
					}
					return null;
				}
				finally {
					done.set(true);
				}
			});
			runAll(tasks);
			assertNoDuplicates(writer);
		}
	}

	/**
	 * Everything a shard does to its taxonomy at once. A reader must hold every category that was added before it opened.
	 */
	@Test
	public void addsCommitsSnapshotsAndReaders(@TempDir Path path) throws Exception {
		Map<FacetLabel, Integer> ordinals = new ConcurrentHashMap<>();
		List<FacetLabel> added = Collections.synchronizedList(new ArrayList<>());
		try (Directory directory = new MappedDirectory(path)) {
			// The later rounds open a taxonomy that already has categories
			for (int round = 0; round < 3; round++) {
				try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE_OR_APPEND, new ZuliaTaxonomyWriterCache(32))) {
					writer.commit();
					AtomicInteger adding = new AtomicInteger(8);
					List<Callable<Void>> tasks = new ArrayList<>();
					for (int thread = 0; thread < 8; thread++) {
						SplittableRandom random = new SplittableRandom(100L * round + thread);
						int newest = 20_000 * (round + 1);
						tasks.add(() -> {
							try {
								for (int i = 0; i < 15_000; i++) {
									FacetLabel label = randomLabel(random, newest);
									int ordinal = writer.addCategory(label);
									Integer earlier = ordinals.putIfAbsent(label, ordinal);
									if (earlier == null) {
										added.add(label);
									}
									else {
										assertEquals(earlier, ordinal, () -> "ordinal of " + label);
									}
								}
								return null;
							}
							finally {
								adding.decrementAndGet();
							}
						});
					}
					tasks.add(() -> {
						while (adding.get() > 0) {
							writer.commit();
							IndexCommit snapshot = writer.getDeletionPolicy().snapshot();
							Thread.sleep(2);
							writer.getDeletionPolicy().release(snapshot);
						}
						return null;
					});
					for (int thread = 0; thread < 2; thread++) {
						SplittableRandom random = new SplittableRandom(thread);
						tasks.add(() -> {
							while (adding.get() > 0) {
								int size = added.size();
								try (var reader = new DirectoryTaxonomyReader(writer)) {
									for (int i = 0; i < 200 && size > 0; i++) {
										assertStored(reader, added.get(random.nextInt(size)), ordinals);
									}
								}
							}
							return null;
						});
					}
					runAll(tasks);
					assertNoDuplicates(writer);
				}
			}
			try (var reader = new DirectoryTaxonomyReader(directory)) {
				for (FacetLabel label : added) {
					assertStored(reader, label, ordinals);
				}
			}
		}
	}

	/**
	 * Every ordinal handed out before the close must be stored, and the close must release every file.
	 */
	@Test
	public void closeWhileAdding(@TempDir Path path) throws Exception {
		Map<FacetLabel, Integer> ordinals = new ConcurrentHashMap<>();
		try (MappedDirectory directory = new MappedDirectory(path)) {
			for (int round = 0; round < 20; round++) {
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE_OR_APPEND, new ZuliaTaxonomyWriterCache(16));
				CountDownLatch adding = new CountDownLatch(400);
				List<Callable<Void>> tasks = new ArrayList<>();
				for (int thread = 0; thread < 4; thread++) {
					SplittableRandom random = new SplittableRandom(100L * round + thread);
					int newest = 500 * (round + 1);
					tasks.add(() -> {
						try {
							while (true) {
								FacetLabel label = randomLabel(random, newest);
								int ordinal = writer.addCategory(label);
								Integer earlier = ordinals.putIfAbsent(label, ordinal);
								assertEquals(earlier != null ? earlier : ordinal, ordinal, () -> "ordinal of " + label);
								adding.countDown();
							}
						}
						catch (AlreadyClosedException e) {
							return null;
						}
					});
				}
				tasks.add(() -> {
					try {
						adding.await();
					}
					finally {
						writer.close();
					}
					return null;
				});
				runAll(tasks);
				assertEquals(0, directory.openFiles.get(), "files still open after the close");
				try (var reader = new DirectoryTaxonomyReader(directory)) {
					for (FacetLabel label : ordinals.keySet()) {
						assertStored(reader, label, ordinals);
					}
				}
			}
		}
	}

	/**
	 * The last commit of a close can fail. The shard must still be able to open its taxonomy again without a restart.
	 */
	@ParameterizedTest
	@EnumSource(value = Fault.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
	public void failedCloseReleasesEverything(Fault fault, @TempDir Path path) throws Exception {
		Map<FacetLabel, Integer> committed = new HashMap<>();
		try (MappedDirectory directory = new MappedDirectory(path)) {
			var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16));
			for (int i = 0; i < 1_000; i++) {
				FacetLabel label = new FacetLabel("author", "a" + i);
				committed.put(label, writer.addCategory(label));
			}
			writer.commit();
			for (int i = 0; i < 1_000; i++) {
				writer.addCategory(new FacetLabel("author", "a" + i));
				writer.addCategory(new FacetLabel("author", "uncommitted" + i));
			}
			assertTrue(directory.openFiles.get() > 0, "the lookup must hold files before the close");

			directory.fault = fault;
			assertThrows(IOException.class, writer::close);
			directory.fault = Fault.NONE;

			assertEquals(0, directory.openFiles.get(), "files still open after the failed close");
			try (var reopened = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(16))) {
				for (Map.Entry<FacetLabel, Integer> entry : committed.entrySet()) {
					assertEquals(entry.getValue(), reopened.addCategory(entry.getKey()), () -> "ordinal of " + entry.getKey());
				}
				reopened.addCategory(new FacetLabel("author", "uncommitted1"));
				assertNoDuplicates(reopened);
			}
		}
	}

	/**
	 * A rollback cleans up the directory, which can fail like any other access to the disk.
	 */
	@Test
	public void failedRollbackReleasesEverything(@TempDir Path path) throws Exception {
		try (MappedDirectory directory = new MappedDirectory(path)) {
			var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16));
			FacetLabel committed = new FacetLabel("author", "committed");
			int ordinal = writer.addCategory(committed);
			writer.commit();
			for (int i = 0; i < 100; i++) {
				writer.addCategory(new FacetLabel("author", "uncommitted" + i));
			}
			// No longer cached and not seen by the lookup, so this makes it open the uncommitted segment
			writer.addCategory(new FacetLabel("author", "uncommitted0"));
			assertTrue(directory.openFiles.get() > 0, "the lookup must hold files before the rollback");

			directory.fault = Fault.LIST_FILES;
			assertThrows(IOException.class, writer::rollback);
			directory.fault = Fault.NONE;

			assertEquals(0, directory.openFiles.get(), "files still open after the failed rollback");
			try (var reopened = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(16))) {
				assertEquals(ordinal + 1, reopened.getSize(), "only the committed categories are left");
				assertEquals(ordinal, reopened.addCategory(committed));
			}
		}
	}

	/**
	 * A read that fails in the middle of a lookup must not turn a category that exists into a new one.
	 */
	@Test
	public void failedReadsDoNotAddCategoriesAgain() throws Exception {
		AtomicInteger readsUntilFailure = new AtomicInteger(Integer.MAX_VALUE);
		Map<FacetLabel, Integer> ordinals = new HashMap<>();
		try (Directory directory = new FailingDirectory(new ByteBuffersDirectory(), readsUntilFailure)) {
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(1))) {
				for (int i = 0; i < 5_000; i++) {
					FacetLabel label = new FacetLabel("author", "a" + i);
					ordinals.put(label, writer.addCategory(label));
				}
			}
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(1))) {
				SplittableRandom random = new SplittableRandom(5);
				int failures = 0;
				for (int i = 0; i < 20_000; i++) {
					FacetLabel label = new FacetLabel("author", "a" + random.nextInt(5_000));
					readsUntilFailure.set(random.nextInt(60));
					boolean failed = false;
					try {
						assertEquals(ordinals.get(label), writer.addCategory(label), () -> "ordinal of " + label);
					}
					catch (IOException e) {
						failed = true;
						failures++;
					}
					finally {
						readsUntilFailure.set(Integer.MAX_VALUE);
					}
					if (failed) {
						assertEquals(ordinals.get(label), writer.addCategory(label), () -> "ordinal of " + label + " right after its lookup failed");
					}
				}
				assertTrue(failures > 100, "only " + failures + " lookups failed, expected more than 100");
				assertEquals(ordinals.size() + 2, writer.getSize(), "root, the dimension and one ordinal per category");
			}
		}
	}

	/**
	 * Lucene loads the parents of all categories on first use. When that fails, no later category may end up without its parent.
	 */
	@Test
	public void failedReadsDoNotLoseParents() throws Exception {
		AtomicInteger readsUntilFailure = new AtomicInteger(Integer.MAX_VALUE);
		try (Directory directory = new FailingDirectory(new ByteBuffersDirectory(), readsUntilFailure)) {
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(8))) {
				for (int i = 0; i < 1_000; i++) {
					writer.addCategory(new FacetLabel("hierarchy", "parent" + i % 40, "child" + i));
				}
			}
			int failures = 0;
			boolean failed = true;
			// The load comes after the reads of the lookup, so this goes on until every read of an add works
			for (int reads = 0; failed; reads += 1 + reads / 10) {
				failed = false;
				String prefix = "new" + reads + "_";
				try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(8))) {
					for (int i = 0; i < 20; i++) {
						readsUntilFailure.set(reads);
						try {
							writer.addCategory(new FacetLabel("hierarchy", "parent" + i, prefix + i));
						}
						catch (IOException | RuntimeException e) {
							failed = true;
							failures++;
						}
						finally {
							readsUntilFailure.set(Integer.MAX_VALUE);
						}
					}
					for (int i = 0; i < 20; i++) {
						int parent = writer.addCategory(new FacetLabel("hierarchy", "parent" + i));
						FacetLabel label = new FacetLabel("hierarchy", "parent" + i, prefix + i);
						assertEquals(parent, writer.getParent(writer.addCategory(label)), () -> "parent of " + label);
					}
				}
			}
			assertTrue(failures > 100, "only " + failures + " adds failed, expected more than 100");
		}
	}

	/**
	 * Fails a lookup at every read it makes while it opens the taxonomy. A reader that was already open by then must be closed.
	 */
	@Test
	public void failedReadsLeaveNoFilesOpen(@TempDir Path path) throws Exception {
		AtomicInteger readsUntilFailure = new AtomicInteger(Integer.MAX_VALUE);
		FacetLabel label = new FacetLabel("author", "known");
		try (MappedDirectory mapped = new MappedDirectory(path)) {
			Directory directory = new FailingDirectory(mapped, readsUntilFailure);
			int ordinal;
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16))) {
				ordinal = writer.addCategory(label);
			}
			int found = -1;
			int failures = 0;
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(16))) {
				for (int reads = 0; found == -1; reads++) {
					readsUntilFailure.set(reads);
					try {
						found = writer.addCategory(label);
					}
					catch (IOException e) {
						failures++;
					}
					finally {
						readsUntilFailure.set(Integer.MAX_VALUE);
					}
				}
			}
			assertEquals(ordinal, found);
			assertTrue(failures > 10, "only " + failures + " lookups failed, expected more than 10");
			assertEquals(0, mapped.openFiles.get(), "files still open after the writer closed");
		}
	}

	/**
	 * Any read of an open can fail. The next open must not find the write lock taken.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	public void failedOpenReleasesEverything(boolean existing, @TempDir Path path) throws Exception {
		FacetLabel label = new FacetLabel("author", "a");
		int failures = 0;
		boolean opened = false;
		for (int reads = 0; !opened; reads += 1 + reads / 10) {
			Path taxonomy = path.resolve("taxonomy" + reads);
			try (MappedDirectory directory = new MappedDirectory(taxonomy)) {
				if (existing) {
					try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16))) {
						writer.addCategory(label);
					}
				}
				AtomicInteger readsUntilFailure = new AtomicInteger(reads);
				Directory failing = new FailingDirectory(directory, readsUntilFailure);
				try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", failing, OpenMode.CREATE_OR_APPEND, new ZuliaTaxonomyWriterCache(16))) {
					readsUntilFailure.set(Integer.MAX_VALUE);
					opened = true;
				}
				catch (IOException e) {
					failures++;
				}
				assertEquals(0, directory.openFiles.get(), "files still open after " + failures + " failed opens");
				try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE_OR_APPEND, new ZuliaTaxonomyWriterCache(16))) {
					assertEquals(2, writer.addCategory(label), "the root and the dimension come first");
				}
			}
		}
		assertTrue(failures > 5, "only " + failures + " opens failed, expected more than 5");
	}

	/**
	 * Lucene stores the category and does not count it when the add is interrupted while it waits for merges.
	 */
	@Test
	public void interruptedAddGivesNoWrongOrdinals() throws Exception {
		AtomicBoolean interrupt = new AtomicBoolean();
		Map<FacetLabel, Integer> ordinals = new HashMap<>();
		Map<FacetLabel, Integer> interrupted = new HashMap<>();
		try (Directory directory = new ByteBuffersDirectory()) {
			try (var writer = new SnapshotDirectoryTaxonomyWriter("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16),
					new AtomicReference<>()) {
				@Override
				protected IndexWriterConfig createIndexWriterConfig(OpenMode openMode) {
					return super.createIndexWriterConfig(openMode).setMaxBufferedDocs(2).setMergeScheduler(new InterruptedScheduler(interrupt));
				}
			}) {
				for (int i = 0; i < 100; i++) {
					FacetLabel label = new FacetLabel("author", "a" + i);
					ordinals.put(label, writer.addCategory(label));
				}
				interrupt.set(true);
				// Only an add that writes a segment can wait for merges
				for (int i = 0; interrupt.get(); i++) {
					assertTrue(i < 10, "none of 10 adds was interrupted");
					FacetLabel label = new FacetLabel("author", "next" + i);
					try {
						ordinals.put(label, writer.addCategory(label));
					}
					catch (ThreadInterruptedException e) {
						// Stored, so it has the ordinal after the last one that was counted
						interrupted.put(label, writer.getSize());
					}
				}
				int counted = writer.getSize();

				List<FacetLabel> newLabels = new ArrayList<>(interrupted.keySet());
				for (int i = 0; i < 5; i++) {
					newLabels.add(new FacetLabel("author", "after" + i));
				}
				for (FacetLabel label : newLabels) {
					var refused = assertThrows(IllegalStateException.class, () -> writer.addCategory(label));
					assertTrue(refused.getMessage().startsWith("Cannot add facet value <author/" + label.components[1] + "> to index test:s0 "),
							refused.getMessage());
					assertTrue(refused.getMessage().contains("stores " + (counted + 1) + " entries but its writer counted " + counted), refused.getMessage());
				}
				for (Map.Entry<FacetLabel, Integer> entry : ordinals.entrySet()) {
					assertEquals(entry.getValue(), writer.addCategory(entry.getKey()), () -> "ordinal of " + entry.getKey());
				}
				writer.commit();
			}
			try (var reopened = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(16))) {
				for (int i = 0; i < 5; i++) {
					reopened.addCategory(new FacetLabel("author", "after" + i));
				}
				ordinals.putAll(interrupted);
				for (Map.Entry<FacetLabel, Integer> entry : ordinals.entrySet()) {
					assertEquals(entry.getValue(), reopened.addCategory(entry.getKey()), () -> "ordinal of " + entry.getKey());
				}
				assertNoDuplicates(reopened);
			}
		}
	}

	/**
	 * Closing Lucene's reader clears the cache, which may only happen once.
	 */
	@Test
	public void newCategoriesDoNotClearTheCache() throws Exception {
		ZuliaTaxonomyWriterCache cache = new ZuliaTaxonomyWriterCache(16);
		FacetLabel known = new FacetLabel("author", "known");
		try (Directory directory = new ByteBuffersDirectory();
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, cache)) {
			int ordinal = writer.addCategory(known);
			writer.addCategory(new FacetLabel("author", "new"));
			assertEquals(ordinal, cache.get(known));
		}
	}

	/**
	 * Lucene's reader holds the segments that an opened or replaced taxonomy started with, so it must not stay open.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	public void mergedSegmentsOfTheOpenAreDeleted(boolean replaced, @TempDir Path path, @TempDir Path replacement) throws Exception {
		try (MappedDirectory directory = new MappedDirectory(path)) {
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16))) {
				for (int i = 0; i < 5; i++) {
					writer.addCategory(new FacetLabel("author", "old" + i));
					writer.commit();
				}
			}
			Set<String> atOpen = segmentFiles(directory);
			try (var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.APPEND, new ZuliaTaxonomyWriterCache(16))) {
				if (replaced) {
					addAndCommit(writer, "replaced", 1, 100);
					try (Directory other = new MappedDirectory(replacement)) {
						try (var otherWriter = new DirectoryTaxonomyWriter(other, OpenMode.CREATE)) {
							otherWriter.addCategory(new FacetLabel("author", "other"));
						}
						writer.replaceTaxonomy(other);
					}
					writer.commit();
					atOpen = segmentFiles(directory);
				}
				addAndCommit(writer, "few", 20, 100);
				assertDeleted(writer, directory, atOpen);
			}
		}
	}

	/**
	 * A lookup of a category that its reader had not seen makes it hold the segments of that moment.
	 */
	@Test
	public void mergedSegmentsAreDeletedAfterCommits(@TempDir Path path) throws Exception {
		try (MappedDirectory directory = new MappedDirectory(path);
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(16))) {
			writer.commit();
			Set<String> root = segmentFiles(directory);
			addAndCommit(writer, "early", 5, 100);
			for (int i = 0; i < 100; i++) {
				writer.addCategory(new FacetLabel("author", "seen" + i));
			}
			writer.addCategory(new FacetLabel("author", "seen0"));
			writer.commit();
			Set<String> seen = segmentFiles(directory);
			seen.removeAll(root);
			addAndCommit(writer, "late", 20, 100);
			assertDeleted(writer, directory, seen);
		}
	}

	/**
	 * An index with frequent commits must not get a second segment for each of them.
	 */
	@Test
	public void oneSegmentPerSmallCommit(@TempDir Path path) throws Exception {
		try (MappedDirectory directory = new MappedDirectory(path);
				var writer = SnapshotDirectoryTaxonomyWriter.open("test:s0", directory, OpenMode.CREATE, new ZuliaTaxonomyWriterCache(4096))) {
			addAndCommit(writer, "a", 200, 10);
			int written = directory.segmentsWritten.get();
			// 200 for the commits and about one merge for every 9 of them
			assertTrue(written < 240, written + " segments were written for 200 commits, expected fewer than 240");
		}
	}

	private static void addAndCommit(SnapshotDirectoryTaxonomyWriter writer, String prefix, int commits, int newCategories) throws IOException {
		for (int commit = 0; commit < commits; commit++) {
			for (int i = 0; i < newCategories; i++) {
				writer.addCategory(new FacetLabel("author", prefix + commit + "_" + i));
			}
			writer.commit();
		}
	}

	private static Set<String> segmentFiles(Directory directory) throws IOException {
		return new HashSet<>(SegmentInfos.readLatestCommit(directory).files(false));
	}

	/**
	 * Merges run in the background, so this gives them time. The few categories it adds are what lets the readers move on.
	 */
	private static void assertDeleted(SnapshotDirectoryTaxonomyWriter writer, MappedDirectory directory, Set<String> files) throws Exception {
		for (int attempt = 0; attempt < 200 && directory.existsAny(files); attempt++) {
			Thread.sleep(50);
			addAndCommit(writer, "attempt" + attempt, 1, 1);
		}
		assertFalse(directory.existsAny(files), "merged segments are still on disk while the writer is open");
	}

	private static void assertStored(DirectoryTaxonomyReader reader, FacetLabel label, Map<FacetLabel, Integer> ordinals) throws IOException {
		int ordinal = ordinals.get(label);
		assertEquals(ordinal, reader.getOrdinal(label), () -> "stored ordinal of " + label);
		assertEquals(label, reader.getPath(ordinal), () -> "label stored for ordinal " + ordinal);
		assertEquals(reader.getOrdinal(label.subpath(label.length - 1)), reader.getParallelTaxonomyArrays().parents().get(ordinal), () -> "parent of " + label);
	}

	/**
	 * Reads every ordinal back, so a second ordinal is found even when no caller was given it twice.
	 */
	private static void assertNoDuplicates(SnapshotDirectoryTaxonomyWriter writer) throws IOException {
		try (var reader = new DirectoryTaxonomyReader(writer)) {
			Map<FacetLabel, Integer> stored = new HashMap<>();
			for (int ordinal = 0; ordinal < reader.getSize(); ordinal++) {
				FacetLabel label = reader.getPath(ordinal);
				Integer earlier = stored.put(label, ordinal);
				assertNull(earlier, () -> label + " has more than one ordinal");
			}
		}
	}

	private static void runAll(List<Callable<Void>> tasks) throws Exception {
		try (var threads = Executors.newFixedThreadPool(tasks.size())) {
			List<Future<Void>> futures = new ArrayList<>();
			for (Callable<Void> task : tasks) {
				futures.add(threads.submit(task));
			}
			for (Future<Void> future : futures) {
				try {
					future.get();
				}
				catch (ExecutionException e) {
					threads.shutdownNow();
					throw e;
				}
			}
		}
	}

	/**
	 * Mostly values close to the newest, which are the ones the reader has not seen, and some old ones.
	 */
	private static FacetLabel randomLabel(SplittableRandom random, int newest) {
		int value = random.nextInt(4) == 0 ? random.nextInt(newest) : Math.max(0, newest - 1 - random.nextInt(200));
		return switch (random.nextInt(6)) {
			case 0 -> new FacetLabel("hierarchy", "parent" + value % 300, "child" + value);
			case 1 -> new FacetLabel("small", "value" + value % 20);
			case 2 -> new FacetLabel("institution", "value" + value);
			default -> new FacetLabel("author", "value" + value);
		};
	}

	private enum Fault {
		NONE,
		/**
		 * A full disk, which also closes the index writer
		 */
		CREATE_FILE,
		/**
		 * Fails the commit and leaves the index writer open
		 */
		SYNC,
		/**
		 * Fails the cleanup of a rollback, which looks for files that no commit uses
		 */
		LIST_FILES
	}

	/**
	 * Memory mapped as in production, so a read after a close fails. Skips the slow syncs and counts the open files.
	 */
	private static final class MappedDirectory extends FilterDirectory {

		private final AtomicInteger openFiles = new AtomicInteger();
		private final AtomicInteger segmentsWritten = new AtomicInteger();
		private volatile Fault fault = Fault.NONE;

		private MappedDirectory(Path path) throws IOException {
			super(new MMapDirectory(path));
		}

		@Override
		public IndexOutput createOutput(String name, IOContext context) throws IOException {
			failOn(Fault.CREATE_FILE);
			if (name.endsWith(".si")) {
				segmentsWritten.incrementAndGet();
			}
			return super.createOutput(name, context);
		}

		@Override
		public void sync(Collection<String> names) throws IOException {
			failOn(Fault.SYNC);
		}

		@Override
		public String[] listAll() throws IOException {
			failOn(Fault.LIST_FILES);
			return super.listAll();
		}

		private void failOn(Fault expected) throws IOException {
			if (fault == expected) {
				throw new IOException(expected + " failed on purpose");
			}
		}

		@Override
		public void syncMetaData() {
		}

		private boolean existsAny(Set<String> names) throws IOException {
			return !Collections.disjoint(Set.of(listAll()), names);
		}

		@Override
		public IndexInput openInput(String name, IOContext context) throws IOException {
			IndexInput input = super.openInput(name, context);
			openFiles.incrementAndGet();
			AtomicBoolean open = new AtomicBoolean(true);
			return new FilterIndexInput("counted " + name, input) {
				@Override
				public void close() throws IOException {
					if (open.compareAndSet(true, false)) {
						openFiles.decrementAndGet();
					}
					super.close();
				}

				@Override
				public IndexInput clone() {
					return in.clone();
				}

				@Override
				public IndexInput slice(String description, long offset, long length) throws IOException {
					return in.slice(description, offset, length);
				}
			};
		}
	}

	/**
	 * Interrupts one add at the point where Lucene waits for merges to catch up.
	 */
	private static final class InterruptedScheduler extends SerialMergeScheduler {

		private final AtomicBoolean interrupt;

		private InterruptedScheduler(AtomicBoolean interrupt) {
			this.interrupt = interrupt;
		}

		@Override
		public synchronized void merge(MergeSource mergeSource, MergeTrigger trigger) throws IOException {
			if (trigger == MergeTrigger.SEGMENT_FLUSH && interrupt.getAndSet(false)) {
				throw new ThreadInterruptedException(new InterruptedException("interrupted on purpose"));
			}
			super.merge(mergeSource, trigger);
		}
	}

	private static final class FailingDirectory extends FilterDirectory {

		private final AtomicInteger readsUntilFailure;

		private FailingDirectory(Directory in, AtomicInteger readsUntilFailure) {
			super(in);
			this.readsUntilFailure = readsUntilFailure;
		}

		@Override
		public IndexInput openInput(String name, IOContext context) throws IOException {
			return new FailingInput(super.openInput(name, context), readsUntilFailure);
		}
	}

	private static final class FailingInput extends FilterIndexInput {

		private final AtomicInteger readsUntilFailure;

		private FailingInput(IndexInput in, AtomicInteger readsUntilFailure) {
			super("failing " + in, in);
			this.readsUntilFailure = readsUntilFailure;
		}

		private void read() throws IOException {
			if (readsUntilFailure.get() != Integer.MAX_VALUE && readsUntilFailure.getAndDecrement() <= 0) {
				throw new IOException("read failed on purpose");
			}
		}

		@Override
		public byte readByte() throws IOException {
			read();
			return super.readByte();
		}

		@Override
		public void readBytes(byte[] bytes, int offset, int length) throws IOException {
			read();
			super.readBytes(bytes, offset, length);
		}

		@Override
		public IndexInput clone() {
			return new FailingInput(in.clone(), readsUntilFailure);
		}

		@Override
		public IndexInput slice(String description, long offset, long length) throws IOException {
			return new FailingInput(in.slice(description, offset, length), readsUntilFailure);
		}
	}
}
