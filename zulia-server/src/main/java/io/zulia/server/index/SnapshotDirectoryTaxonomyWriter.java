package io.zulia.server.index;

import io.zulia.server.index.cache.ZuliaTaxonomyWriterCache;
import org.apache.lucene.document.Document;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.facet.taxonomy.TaxonomyReader;
import org.apache.lucene.facet.taxonomy.directory.DirectoryTaxonomyWriter;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexWriterConfig.OpenMode;
import org.apache.lucene.index.SnapshotDeletionPolicy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.IOUtils;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;

// Ported from Lucene 9's IndexAndTaxonomyRevision.SnapshotDirectoryTaxonomyWriter (removed in Lucene 10).
// Installs a SnapshotDeletionPolicy on the taxonomy's internal IndexWriter so segment replication can grab
// a consistent IndexCommit for the taxonomy directory.
public class SnapshotDirectoryTaxonomyWriter extends DirectoryTaxonomyWriter {

	// Gives open() the instance when the super constructor fails after it took the write lock
	private final AtomicReference<SnapshotDirectoryTaxonomyWriter> opening;
	private final String shardName;
	private final ZuliaTaxonomyWriterCache cache;
	private final TaxonomyLookup lookup;

	// Set by the super constructor
	private IndexWriter taxonomyIndexWriter;
	private SnapshotDeletionPolicy snapshotDeletionPolicy;

	private boolean parentsLoaded;
	private int lastAddedOrdinal = -1;

	/**
	 * Opens the taxonomy. A failure releases every file and the write lock, so the shard can be opened again without a restart.
	 *
	 * @param shardName names the shard in errors, such as myIndex:s0
	 */
	public static SnapshotDirectoryTaxonomyWriter open(String shardName, Directory directory, OpenMode openMode, ZuliaTaxonomyWriterCache cache)
			throws IOException {
		AtomicReference<SnapshotDirectoryTaxonomyWriter> opening = new AtomicReference<>();
		try {
			return new SnapshotDirectoryTaxonomyWriter(shardName, directory, openMode, cache, opening);
		}
		catch (IOException | RuntimeException | Error e) {
			SnapshotDirectoryTaxonomyWriter failed = opening.get();
			if (failed != null) {
				failed.releaseAfter(e);
			}
			throw e;
		}
	}

	/**
	 * Use {@link #open}, which cleans up after a failure.
	 */
	SnapshotDirectoryTaxonomyWriter(String shardName, Directory directory, OpenMode openMode, ZuliaTaxonomyWriterCache cache,
			AtomicReference<SnapshotDirectoryTaxonomyWriter> opening) throws IOException {
		this.opening = opening;
		super(directory, openMode, cache);
		this.shardName = shardName;
		this.cache = cache;
		this.lookup = new TaxonomyLookup(taxonomyIndexWriter);
	}

	@Override
	protected IndexWriter openIndexWriter(Directory directory, IndexWriterConfig config) throws IOException {
		taxonomyIndexWriter = super.openIndexWriter(directory, config);
		opening.set(this);
		return taxonomyIndexWriter;
	}

	/**
	 * Same answer as the super method, which opens a new terms enum in every segment for every category that is not cached. The answer
	 * never depends on what the cache holds, a cache miss only costs a search.
	 */
	@Override
	protected synchronized int findCategory(FacetLabel categoryPath) throws IOException {
		// Null while Lucene's constructor adds the root category
		if (lookup == null) {
			return super.findCategory(categoryPath);
		}
		int cached = cache.get(categoryPath);
		if (cached >= 0) {
			return cached;
		}
		int ordinal = lookup.find(categoryPath);
		if (ordinal == TaxonomyLookup.NOT_FOUND || ordinal >= getSize()) {
			checkLastAdd(categoryPath);
			loadParents();
		}
		if (ordinal > 0) {
			cache.put(categoryPath, ordinal);
		}
		return ordinal;
	}

	/**
	 * Loads the parents of all categories. Lucene does that after it stored the new category, and a failed read then leaves gaps.
	 * Nothing else uses Lucene's reader, which would keep the files of merged segments on disk, so it is closed. That also clears the cache.
	 */
	private void loadParents() throws IOException {
		if (!parentsLoaded) {
			getParent(TaxonomyReader.ROOT_ORDINAL);
			super.closeResources();
			parentsLoaded = true;
		}
	}

	/**
	 * Lucene counts a category only after its add returns. An interrupt while the add waits for merges leaves the category stored and not
	 * counted, and every later category would get an ordinal that is one too low.
	 */
	private void checkLastAdd(FacetLabel newCategory) throws IOException {
		int counted = getSize();
		if (lastAddedOrdinal < counted) {
			return;
		}
		int stored = lookup.countStored();
		if (stored != counted) {
			String value = String.join("/", Arrays.asList(newCategory.components).subList(0, newCategory.length));
			throw new IllegalStateException(
					"Cannot add facet value <" + value + "> to index " + shardName + " because an earlier add did not finish. The taxonomy stores " + stored
							+ " entries but its writer counted " + counted
							+ ", so a new value would get a wrong ordinal. New facet values are refused until the shard is reopened, for example by restarting this node");
		}
		lastAddedOrdinal = -1;
	}

	/**
	 * Lucene calls this under the writer lock right before it adds a category.
	 */
	@Override
	protected void enrichOrdinalDocument(Document document, FacetLabel categoryPath) {
		// Null while Lucene's constructor adds the root category
		if (lookup != null) {
			lookup.beforeAdd(categoryPath);
			lastAddedOrdinal = getSize();
		}
	}

	/**
	 * Lets the lookup move on to the new segments. Until it does it keeps the files of merged segments on disk.
	 */
	@Override
	public synchronized long commit() throws IOException {
		long sequenceNumber = super.commit();
		lookup.refreshBeforeNextFind();
		return sequenceNumber;
	}

	@Override
	public synchronized void replaceTaxonomy(Directory taxoDir) throws IOException {
		lookup.close();
		super.replaceTaxonomy(taxoDir);
		parentsLoaded = false;
		lastAddedOrdinal = -1;
	}

	/**
	 * Lucene commits first and releases nothing when that fails, which keeps files open and the write lock held until a restart. The
	 * rollback drops only categories that no committed document uses.
	 */
	@Override
	public synchronized void close() throws IOException {
		try {
			super.close();
		}
		catch (IOException | RuntimeException | Error e) {
			releaseAfter(e);
			throw e;
		}
	}

	/**
	 * Lucene keeps its reader and the lookup open when the rollback of the index writer fails.
	 */
	@Override
	public synchronized void rollback() throws IOException {
		try {
			super.rollback();
		}
		catch (IOException | RuntimeException | Error e) {
			IOUtils.closeWhileSuppressingExceptions(e, this::closeResources);
			throw e;
		}
	}

	private void releaseAfter(Throwable failure) {
		IOUtils.closeWhileSuppressingExceptions(failure, this::rollback);
	}

	@Override
	protected synchronized void closeResources() throws IOException {
		try (lookup) {
			super.closeResources();
		}
	}

	@Override
	protected IndexWriterConfig createIndexWriterConfig(OpenMode openMode) {
		IndexWriterConfig config = super.createIndexWriterConfig(openMode);
		snapshotDeletionPolicy = new SnapshotDeletionPolicy(config.getIndexDeletionPolicy());
		config.setIndexDeletionPolicy(snapshotDeletionPolicy);
		return config;
	}

	public SnapshotDeletionPolicy getDeletionPolicy() {
		return snapshotDeletionPolicy;
	}
}
