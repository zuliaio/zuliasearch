package io.zulia.client.command.builder;

import io.zulia.client.command.BatchFetch;
import io.zulia.message.ZuliaQuery.FetchType;
import io.zulia.message.ZuliaQuery.ScoredResult;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class FetchHits implements DocumentOptions {

	public static final int DEFAULT_BATCH_SIZE = 250;

	private final List<ScoredResult> hits;
	private final List<String> documentFields = new ArrayList<>();
	private final List<String> documentMaskedFields = new ArrayList<>();
	private FetchType resultFetchType = FetchType.FULL;
	private int batchSize = DEFAULT_BATCH_SIZE;
	private boolean realtime;

	public FetchHits(Collection<ScoredResult> hits) {
		this.hits = List.copyOf(hits);
	}

	public List<ScoredResult> getHits() {
		return hits;
	}

	public int getBatchSize() {
		return batchSize;
	}

	/**
	 * @param batchSize - number of documents to load with each request
	 */
	public FetchHits setBatchSize(int batchSize) {
		if (batchSize <= 0) {
			throw new IllegalArgumentException("Batch size must be greater than 0");
		}
		this.batchSize = batchSize;
		return this;
	}

	/**
	 * @param resultFetchType - FULL or ALL, because a hit without a document is treated as missing
	 */
	public FetchHits setResultFetchType(FetchType resultFetchType) {
		if (!FetchType.FULL.equals(resultFetchType) && !FetchType.ALL.equals(resultFetchType)) {
			throw new IllegalArgumentException("Fetching hits requires a fetch type of FULL or ALL but was <" + resultFetchType + ">");
		}
		this.resultFetchType = resultFetchType;
		return this;
	}

	@Override
	public FetchHits addDocumentField(String documentField) {
		documentFields.add(documentField);
		return this;
	}

	@Override
	public FetchHits addDocumentFields(Collection<String> documentFields) {
		this.documentFields.addAll(documentFields);
		return this;
	}

	@Override
	public FetchHits addDocumentMaskedField(String documentMaskedField) {
		documentMaskedFields.add(documentMaskedField);
		return this;
	}

	@Override
	public FetchHits addDocumentMaskedFields(Collection<String> documentMaskedFields) {
		this.documentMaskedFields.addAll(documentMaskedFields);
		return this;
	}

	@Override
	public FetchHits setRealtime(boolean realtime) {
		this.realtime = realtime;
		return this;
	}

	/**
	 * Creates the request for one batch of the hits. Each hit is fetched from the index it was found in, so hits from a search on several indexes or on
	 * an alias for several indexes can be mixed.
	 */
	public BatchFetch createBatchFetch(List<ScoredResult> batch) {
		Map<String, List<String>> indexNameToUniqueIds = new LinkedHashMap<>();
		for (ScoredResult hit : batch) {
			indexNameToUniqueIds.computeIfAbsent(hit.getIndexName(), _ -> new ArrayList<>()).add(hit.getUniqueId());
		}

		BatchFetch batchFetch = new BatchFetch();
		indexNameToUniqueIds.forEach((indexName, uniqueIds) -> batchFetch.addFetchGroup(
				new BatchFetchGroupBuilder(indexName, uniqueIds).setResultFetchType(resultFetchType).addDocumentFields(documentFields)
						.addDocumentMaskedFields(documentMaskedFields).setRealtime(realtime)));
		return batchFetch;
	}
}
