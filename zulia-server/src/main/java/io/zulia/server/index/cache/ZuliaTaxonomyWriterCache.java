package io.zulia.server.index.cache;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import org.apache.lucene.facet.taxonomy.FacetLabel;
import org.apache.lucene.facet.taxonomy.writercache.TaxonomyWriterCache;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Bounded per dimension taxonomy writer cache. It may forget any category at any time and does not say so. Only use it with
 * {@link io.zulia.server.index.SnapshotDirectoryTaxonomyWriter}, which does not rely on the cache to find a category. Plain
 * DirectoryTaxonomyWriter would give a forgotten category a second ordinal.
 */
public class ZuliaTaxonomyWriterCache implements TaxonomyWriterCache {

	private final int maxOrdinalsPerDimension;
	private final ConcurrentHashMap<FacetLabel, Integer> topLevelCache;
	private final ConcurrentHashMap<String, Cache<FacetLabel, Integer>> dimensionCaches;

	public ZuliaTaxonomyWriterCache(int maxOrdinalsPerDimension) {
		this.maxOrdinalsPerDimension = maxOrdinalsPerDimension;
		this.topLevelCache = new ConcurrentHashMap<>();
		this.dimensionCaches = new ConcurrentHashMap<>();
	}

	private String getDimension(FacetLabel categoryPath) {
		return categoryPath.components[0];
	}

	@Override
	public void close() {
		clear();
	}

	@Override
	public int get(FacetLabel categoryPath) {
		if (categoryPath.length <= 1) {
			Integer ordinal = topLevelCache.get(categoryPath);
			return ordinal != null ? ordinal : -1;
		}
		Cache<FacetLabel, Integer> dimensionCache = dimensionCaches.get(getDimension(categoryPath));
		Integer ordinal = dimensionCache != null ? dimensionCache.getIfPresent(categoryPath) : null;
		return ordinal != null ? ordinal : -1;
	}

	/**
	 * Never asks Lucene to refresh its reader, since lookups do not use it.
	 */
	@Override
	public boolean put(FacetLabel categoryPath, int ordinal) {
		if (categoryPath.length <= 1) {
			topLevelCache.put(categoryPath, ordinal);
		}
		else {
			dimensionCaches.computeIfAbsent(getDimension(categoryPath), _ -> CacheBuilder.newBuilder().maximumSize(maxOrdinalsPerDimension).build())
					.put(categoryPath, ordinal);
		}
		return false;
	}

	@Override
	public boolean isFull() {
		return true;
	}

	@Override
	public void clear() {
		topLevelCache.clear();
		dimensionCaches.clear();
	}

	@Override
	public int size() {
		long size = topLevelCache.size();
		for (Cache<FacetLabel, Integer> dimensionCache : dimensionCaches.values()) {
			size += dimensionCache.size();
		}
		return (int) size;
	}
}
