package io.zulia.server.index;

import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

/**
 * Finds the ordinal of a category in the taxonomy index. Categories the open segments do not have yet are tracked here, so a miss always
 * means the category is new and no category gets a second ordinal. Not thread safe, the taxonomy writer calls it under its own lock.
 */
final class TaxonomyLookup implements Closeable {

	static final int NOT_FOUND = -1;

	// Bounds the memory for the categories added since a refresh, about 2 MB for a shard when labels are short
	private static final int MAX_ADDED_SINCE_REFRESH = 16_384;

	private final IndexWriter taxonomyIndexWriter;
	// In the index, but the segments were opened before they were added
	private final Set<BytesRef> addedSinceRefresh = new HashSet<>();
	private boolean refreshDue;
	// Null until the first find, and again after a close
	private TaxonomySegments segments;

	TaxonomyLookup(IndexWriter taxonomyIndexWriter) {
		this.taxonomyIndexWriter = taxonomyIndexWriter;
	}

	/**
	 * Returns the ordinal, or {@link #NOT_FOUND} when the category was never added.
	 */
	int find(FacetLabel category) throws IOException {
		BytesRef term = term(category);
		if (segments == null || refreshDue || addedSinceRefresh.contains(term)) {
			refreshSegments();
		}
		try {
			return segments.find(term);
		}
		catch (IOException | RuntimeException | Error e) {
			// An enum is in an unknown state after a failed seek and could miss a category that exists
			IOUtils.closeWhileHandlingException(this);
			throw e;
		}
	}

	/**
	 * Must be called before the category is added. An add that fails may still have stored it, which the next find of it then sees.
	 */
	void beforeAdd(FacetLabel category) {
		// The encoder leaves spare room in its buffer
		addedSinceRefresh.add(BytesRef.deepCopyOf(term(category)));
		if (addedSinceRefresh.size() >= MAX_ADDED_SINCE_REFRESH) {
			refreshDue = true;
		}
	}

	/**
	 * The stored form. Labels that differ only in broken surrogate pairs are the same category.
	 */
	private static BytesRef term(FacetLabel category) {
		return new BytesRef(FacetsConfig.pathToString(category.components, category.length));
	}

	/**
	 * Counts the categories in the index, which is also the ordinal that the next one gets.
	 */
	int countStored() throws IOException {
		refreshSegments();
		return segments.countCategories();
	}

	void refreshBeforeNextFind() {
		refreshDue = true;
	}

	private void refreshSegments() throws IOException {
		TaxonomySegments old = segments;
		segments = old == null ? TaxonomySegments.open(taxonomyIndexWriter) : old.reopenIfChanged(taxonomyIndexWriter);
		if (old != segments) {
			IOUtils.close(old);
		}
		addedSinceRefresh.clear();
		refreshDue = false;
	}

	@Override
	public void close() throws IOException {
		TaxonomySegments old = segments;
		segments = null;
		IOUtils.close(old);
	}
}
