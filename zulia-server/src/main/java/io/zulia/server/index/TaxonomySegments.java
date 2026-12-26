package io.zulia.server.index;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * An open reader of the taxonomy index with one terms enum per segment. The enums stay open between finds because opening one per
 * segment costs more than the seek itself. Not thread safe.
 */
final class TaxonomySegments implements Closeable {

	// Consts.FULL in Lucene, which is package private
	private static final String TAXONOMY_TERM_FIELD = "$full_path$";

	private final DirectoryReader reader;
	private final List<Segment> segments;

	private TaxonomySegments(DirectoryReader reader, List<Segment> segments) {
		this.reader = reader;
		this.segments = segments;
	}

	static TaxonomySegments open(IndexWriter taxonomyIndexWriter) throws IOException {
		return create(DirectoryReader.open(taxonomyIndexWriter, false, false), Map.of());
	}

	/**
	 * Returns this when nothing changed. Otherwise, the result shares the enums of the unchanged segments, so only it may be used from then
	 * on, and the caller closes this.
	 */
	TaxonomySegments reopenIfChanged(IndexWriter taxonomyIndexWriter) throws IOException {
		DirectoryReader changed = DirectoryReader.openIfChanged(reader, taxonomyIndexWriter, false);
		if (changed == null) {
			return this;
		}
		Map<IndexReader.CacheKey, SegmentEnums> open = new HashMap<>();
		for (Segment segment : segments) {
			open.put(segment.coreKey, segment.enums);
		}
		return create(changed, open);
	}

	/**
	 * Takes over the reader and closes it on a failure.
	 */
	private static TaxonomySegments create(DirectoryReader reader, Map<IndexReader.CacheKey, SegmentEnums> open) throws IOException {
		List<Segment> segments = new ArrayList<>();
		try {
			for (LeafReaderContext leaf : reader.leaves()) {
				IndexReader.CacheKey coreKey = leaf.reader().getCoreCacheHelper().getKey();
				// Both readers share the core of an unchanged segment, so its enums stay valid after the old reader closes
				SegmentEnums enums = open.get(coreKey);
				if (enums == null) {
					enums = new SegmentEnums(Terms.getTerms(leaf.reader(), TAXONOMY_TERM_FIELD).iterator());
				}
				segments.add(new Segment(coreKey, leaf.docBase, enums));
			}
		}
		catch (IOException | RuntimeException | Error e) {
			IOUtils.closeWhileHandlingException(reader);
			throw e;
		}
		return new TaxonomySegments(reader, segments);
	}

	/**
	 * Returns the ordinal, or {@link TaxonomyLookup#NOT_FOUND}. Must not be used again after it throws, since an enum may then miss a term.
	 */
	int find(BytesRef term) throws IOException {
		for (Segment segment : segments) {
			int doc = segment.enums.find(term);
			if (doc != TaxonomyLookup.NOT_FOUND) {
				return segment.docBase + doc;
			}
		}
		return TaxonomyLookup.NOT_FOUND;
	}

	int countCategories() {
		return reader.maxDoc();
	}

	@Override
	public void close() throws IOException {
		reader.close();
	}

	private record Segment(IndexReader.CacheKey coreKey, int docBase, SegmentEnums enums) {
	}

	private static final class SegmentEnums {

		private final TermsEnum terms;
		private PostingsEnum postings;

		private SegmentEnums(TermsEnum terms) {
			this.terms = terms;
		}

		private int find(BytesRef term) throws IOException {
			if (!terms.seekExact(term)) {
				return TaxonomyLookup.NOT_FOUND;
			}
			// A category is one document and is never deleted
			postings = terms.postings(postings, PostingsEnum.NONE);
			return postings.nextDoc();
		}
	}
}
