package io.zulia.server.search;

import io.zulia.message.ZuliaBase.Term;
import io.zulia.message.ZuliaIndex.FieldConfig;
import io.zulia.message.ZuliaQuery;
import io.zulia.message.ZuliaQuery.AnalysisRequest;
import io.zulia.message.ZuliaQuery.AnalysisResult;
import io.zulia.message.ZuliaQuery.CountRequest;
import io.zulia.message.ZuliaQuery.DistinctCountRequest;
import io.zulia.message.ZuliaQuery.FacetGroup;
import io.zulia.message.ZuliaQuery.FieldSort;
import io.zulia.message.ZuliaQuery.IndexShardResponse;
import io.zulia.message.ZuliaQuery.LastIndexResult;
import io.zulia.message.ZuliaQuery.LastResult;
import io.zulia.message.ZuliaQuery.ScoredResult;
import io.zulia.message.ZuliaQuery.ShardQueryResponse;
import io.zulia.message.ZuliaQuery.SortRequest;
import io.zulia.message.ZuliaQuery.StatRequest;
import io.zulia.message.ZuliaServiceOuterClass.InternalQueryResponse;
import io.zulia.message.ZuliaServiceOuterClass.QueryRequest;
import io.zulia.message.ZuliaServiceOuterClass.QueryResponse;
import io.zulia.server.analysis.frequency.TermFreq;
import io.zulia.server.config.SortFieldInfo;
import io.zulia.server.index.ZuliaIndex;
import io.zulia.server.search.aggregation.facets.FacetCombiner;
import io.zulia.server.search.aggregation.stats.StatCombiner;
import io.zulia.server.search.distinct.DistinctCountCombiner;
import io.zulia.server.search.score.ZuliaPostSortingComparator;
import org.apache.lucene.search.TaskExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

public class QueryCombiner {

	private final static Logger LOG = LoggerFactory.getLogger(QueryCombiner.class);
	private final List<InternalQueryResponse> responses;
	private final Map<String, Map<Integer, ShardQueryResponse>> indexToShardQueryResponseMap;
	private final List<ShardQueryResponse> shardResponses;
	private final int pageLimit;
	private final int start;
	private final LastResult lastResult;
	private final List<AnalysisRequest> analysisRequestList;
	private final List<CountRequest> countRequests;
	private final List<DistinctCountRequest> distinctCountRequests;
	private final SortRequest sortRequest;
	private final Collection<ZuliaIndex> indexes;
	private final Map<String, Integer> indexToShardCount;
	private final int vectorTopN;
	private final TaskExecutor mergeExecutor;
	private boolean isShort;

	public QueryCombiner(Collection<ZuliaIndex> indexes, QueryRequest request, List<InternalQueryResponse> responses, ExecutorService pool) {
		this.mergeExecutor = new TaskExecutor(pool);
		this.indexToShardCount = new HashMap<>();

		for (ZuliaIndex zuliaIndex : indexes) {
			indexToShardCount.put(zuliaIndex.getIndexName(), zuliaIndex.getNumberOfShards());
		}

		this.indexes = indexes;

		this.responses = responses;
		this.indexToShardQueryResponseMap = new HashMap<>();
		this.shardResponses = new ArrayList<>();
		this.lastResult = request.getLastResult();
		this.sortRequest = request.getSortRequest();
		this.start = request.getStart();
		this.analysisRequestList = request.getAnalysisRequestList();
		this.countRequests = request.getFacetRequest().getCountRequestList();
		this.distinctCountRequests = request.getDistinctCountList();

		this.isShort = false;

		this.vectorTopN = getMinVectorTopN(request);

		// a vector query can never return more than its top N, so the page is full at whichever limit is lower
		int amount = request.getAmount() + request.getStart();
		this.pageLimit = vectorTopN > 0 ? Math.min(amount, vectorTopN) : amount;

	}

	private static int getMinVectorTopN(QueryRequest request) {
		int minVectorTopN = 0;
		for (ZuliaQuery.Query query : request.getQueryList()) {
			int queryVectorTopN = 0;
			if (query.getQueryType() == ZuliaQuery.Query.QueryType.VECTOR) {
				queryVectorTopN = query.getVectorTopN();
			}
			else if (query.getQueryType() == ZuliaQuery.Query.QueryType.MORE_LIKE_THIS) {
				ZuliaQuery.MoreLikeThisParams mltParams = query.getMoreLikeThisParams();
				boolean hasLexical = !mltParams.getFieldList().isEmpty() && !mltParams.getLikeTextList().isEmpty();
				boolean hasVector = !mltParams.getVectorField().isEmpty() && !mltParams.getResolvedVectorList().isEmpty();
				if (hasVector && !hasLexical) {
					queryVectorTopN = mltParams.getVectorTopN();
				}
			}
			if (queryVectorTopN > 0) {
				minVectorTopN = minVectorTopN == 0 ? queryVectorTopN : Math.min(minVectorTopN, queryVectorTopN);
			}
		}
		return minVectorTopN;
	}


	private void validate() throws Exception {
		for (InternalQueryResponse iqr : responses) {

			for (IndexShardResponse isr : iqr.getIndexShardResponseList()) {
				String indexName = isr.getIndexName();

				for (ShardQueryResponse sr : isr.getShardQueryResponseList()) {
					int shardNumber = sr.getShardNumber();

					Map<Integer, ShardQueryResponse> shardResponseMap = indexToShardQueryResponseMap.computeIfAbsent(indexName, k -> new HashMap<>());

					if (shardResponseMap.containsKey(shardNumber)) {
						throw new Exception("Shard " + shardNumber + " is repeated for " + indexName);
					}
					else {
						shardResponseMap.put(shardNumber, sr);
						shardResponses.add(sr);
					}
				}

			}

		}

		for (ZuliaIndex index : indexes) {
			int numberOfShards = index.getNumberOfShards();
			Map<Integer, ShardQueryResponse> shardResponseMap = indexToShardQueryResponseMap.get(index.getIndexName());

			if (shardResponseMap == null) {
				throw new Exception("Missing index " + index.getIndexName() + "> in response");
			}

			if (shardResponseMap.size() != numberOfShards) {
				throw new Exception("Found " + shardResponseMap.size() + " expected " + numberOfShards);
			}

			for (int shardNumber = 0; shardNumber < numberOfShards; shardNumber++) {
				if (!shardResponseMap.containsKey(shardNumber)) {
					throw new Exception("Missing shard " + shardNumber);
				}
			}
		}
	}

	public QueryResponse getQueryResponse() throws Exception {

		validate();

		long totalHits = 0;
		long returnedHits = 0;
		int shardsCached = 0;
		int shardsPinned = 0;

		for (ShardQueryResponse sr : shardResponses) {
			totalHits += sr.getTotalHits();
			returnedHits += sr.getScoredResultList().size();
			if (sr.getCached()) {
				shardsCached++;
			}
			if (sr.getPinned()) {
				shardsPinned++;
			}

		}

		boolean fullyCached = shardsCached == shardResponses.size();

		QueryResponse.Builder builder = QueryResponse.newBuilder();
		builder.setFullyCached(fullyCached);
		builder.setShardsCached(shardsCached);
		builder.setShardsPinned(shardsPinned);
		builder.setShardsQueried(shardResponses.size());

		int resultsSize = Math.min(pageLimit, (int) returnedHits);

		Map<CountRequest, FacetCombiner> facetCombinerMap = new LinkedHashMap<>();
		Map<StatRequest, StatCombiner> statCombinerMap = new LinkedHashMap<>();

		Map<AnalysisRequest, Map<String, Term.Builder>> analysisRequestToTermMap = new HashMap<>();

		int shardIndex = 0;

		for (ShardQueryResponse sr : shardResponses) {
			for (FacetGroup fg : sr.getFacetGroupList()) {
				CountRequest countRequest = fg.getCountRequest();
				long maxTotalHitsForFacet = countRequest.getMaxTotalHitsForFacet();
				if (maxTotalHitsForFacet == 0 || totalHits <= maxTotalHitsForFacet) {
					FacetCombiner facetCombiner = facetCombinerMap.computeIfAbsent(countRequest,
							countRequest1 -> new FacetCombiner(countRequest, shardResponses.size()));
					facetCombiner.handleFacetGroupForShard(fg, shardIndex);
				}
			}

			for (ZuliaQuery.StatGroupInternal sg : sr.getStatGroupList()) {
				StatRequest statRequest = sg.getStatRequest();
				long maxTotalHitsForFacet = statRequest.getMaxTotalHitsForFacet();
				if (maxTotalHitsForFacet == 0 || totalHits <= maxTotalHitsForFacet) {
					StatCombiner statCombiner = statCombinerMap.computeIfAbsent(statRequest,
							statRequest1 -> new StatCombiner(statRequest, shardResponses.size()));
					statCombiner.handleStatGroupForShard(sg, shardIndex);
				}
			}

			for (AnalysisResult analysisResult : sr.getAnalysisResultList()) {

				AnalysisRequest analysisRequest = analysisResult.getAnalysisRequest();
				Map<String, Term.Builder> termMap = analysisRequestToTermMap.computeIfAbsent(analysisRequest, k -> new HashMap<>());

				for (Term term : analysisResult.getTermsList()) {
					String key = term.getValue();
					Term.Builder termsBuilder = termMap.computeIfAbsent(key, k -> Term.newBuilder().setValue(k).setDocFreq(0).setTermFreq(0));
					termsBuilder.setDocFreq(termsBuilder.getDocFreq() + term.getDocFreq());
					termsBuilder.setScore(termsBuilder.getScore() + term.getScore());
					termsBuilder.setTermFreq(termsBuilder.getTermFreq() + term.getTermFreq());
				}
			}

			shardIndex++;
		}

		for (AnalysisRequest analysisRequest : analysisRequestList) {
			Map<String, Term.Builder> termMap = analysisRequestToTermMap.get(analysisRequest);
			if (termMap != null) {
				List<Term.Builder> terms = new ArrayList<>(termMap.values());
				List<Term.Builder> topTerms = TermFreq.getTopTerms(terms, analysisRequest.getTopN(), analysisRequest.getTermSort());
				AnalysisResult.Builder analysisResultBuilder = AnalysisResult.newBuilder().setAnalysisRequest(analysisRequest);
				topTerms.forEach(analysisResultBuilder::addTerms);
				builder.addAnalysisResult(analysisResultBuilder);
			}
		}

		// a cached shard response can hold its facet groups in another request's order, so follow this request's order
		for (CountRequest countRequest : countRequests) {
			FacetCombiner facetCombiner = facetCombinerMap.remove(countRequest);
			if (facetCombiner != null && facetCombiner.isComplete()) {
				builder.addFacetGroup(facetCombiner.getCombinedFacetGroup());
			}
		}
		// a group whose count request is not in this request is still returned rather than dropped
		for (FacetCombiner facetCombiner : facetCombinerMap.values()) {
			if (facetCombiner.isComplete()) {
				builder.addFacetGroup(facetCombiner.getCombinedFacetGroup());
			}
		}

		for (StatCombiner statCombiner : statCombinerMap.values()) {
			if (statCombiner.isComplete()) {
				builder.addStatGroup(statCombiner.getCombinedStatGroupAndConvertToExternalType());
			}
		}

		for (int i = 0; i < distinctCountRequests.size(); i++) {
			builder.addDistinctCount(DistinctCountCombiner.combine(i, distinctCountRequests.get(i), shardResponses, mergeExecutor));
		}

		Map<String, ScoredResult[]> lastIndexResultMap = createLastIndexResultMapWithPreviousLastResults();
		List<ScoredResult> results;
		if (shardResponses.size() > 1) {
			results = mergeResults((int) returnedHits, resultsSize, lastIndexResultMap);
			if (!isShort && isPageMissingHeldBackHits(resultsSize)) {
				isShort = true;
			}
		}
		else {
			ShardQueryResponse shardQueryResponse = shardResponses.get(0);
			results = shardQueryResponse.getScoredResultList();
			if (!results.isEmpty()) {
				lastIndexResultMap.get(shardQueryResponse.getIndexName())[shardQueryResponse.getShardNumber()] = results.get(results.size() - 1);
			}
		}

		// For vector queries each shard retrieves up to vectorTopN neighbors, so the raw cross-shard sum overcounts as
		// numShards * vectorTopN. Cap the reported total at the global KNN budget rather than clamping it to the returned page
		// size, so totalHits reflects the candidate pool (e.g. 10000) even when only `amount` (e.g. 100) docs are returned.
		if (vectorTopN > 0) {
			totalHits = Math.min(totalHits, vectorTopN);
		}
		builder.setTotalHits(totalHits);

		if (start == 0) {
			builder.addAllResults(results);
		}
		else if (start < results.size()) {
			builder.addAllResults(results.subList(start, results.size()));
		}

		builder.setLastResult(createLastResult(lastIndexResultMap));

		return builder.build();
	}

	private List<ScoredResult> mergeResults(int returnedHits, int resultsSize, Map<String, ScoredResult[]> lastIndexResultMap) throws Exception {

		List<ScoredResult> results = Collections.emptyList();

		boolean sorting = (sortRequest != null && !sortRequest.getFieldSortList().isEmpty());

		List<ScoredResult> mergedResults = new ArrayList<>(returnedHits);
		for (ShardQueryResponse sr : shardResponses) {
			mergedResults.addAll(sr.getScoredResultList());
		}

		if (!mergedResults.isEmpty()) {

			List<FieldSort> fieldSortList = sortRequest != null ? sortRequest.getFieldSortList() : Collections.emptyList();
			HashMap<String, FieldConfig.FieldType> sortTypeMap = createSortTypeMap(fieldSortList);

			Comparator<ScoredResult> comparator = new ZuliaPostSortingComparator(fieldSortList, sortTypeMap);
			mergedResults.sort(comparator);

			results = mergedResults.subList(0, resultsSize);

			for (ScoredResult sr : results) {
				ScoredResult[] lastForShardArr = lastIndexResultMap.get(sr.getIndexName());
				lastForShardArr[sr.getShard()] = sr;
			}

			outside:
			for (ZuliaIndex index : indexes) {
				String indexName = index.getIndexName();
				ScoredResult[] lastForShardArr = lastIndexResultMap.get(indexName);
				ScoredResult lastForIndex = null;
				for (ScoredResult sr : lastForShardArr) {
					if (sr != null) {
						if (lastForIndex == null) {
							lastForIndex = sr;
						}
						else {
							if (comparator.compare(sr, lastForIndex) > 0) {
								lastForIndex = sr;
							}
						}
					}
				}

				if (lastForIndex == null) {
					//this happens when amount from index is zero
					continue;
				}

				double shardTolerance = index.getShardTolerance();

				int numberOfShards = index.getNumberOfShards();
				Map<Integer, ShardQueryResponse> shardResponseMap = indexToShardQueryResponseMap.get(indexName);
				for (int shardNumber = 0; shardNumber < numberOfShards; shardNumber++) {
					ShardQueryResponse sr = shardResponseMap.get(shardNumber);
					if (sr.hasNext()) {
						ScoredResult next = sr.getNext();
						int compare = comparator.compare(lastForIndex, next);
						if (compare > 0) {

							if (sorting) {
								String msg = "Result set did not return the most relevant sorted documents for index " + indexName + "\n";
								msg += "    Last for index from shard <" + lastForIndex.getShard() + "> has sort values <" + lastForIndex.getSortValues()
										+ ">\n";
								msg += "    Next for shard <" + next.getShard() + ">  has sort values <" + next.getSortValues() + ">\n";
								msg += "    Last for shards: \n";
								msg += "      " + Arrays.toString(lastForShardArr) + "\n";
								msg += "    Results: \n";
								msg += "      " + results + "\n";
								msg += "    If this happens frequently increase requestFactor or minShardRequest\n";
								msg += "    Retrying with full request.\n";
								LOG.error(msg);

								isShort = true;
								break outside;
							}

							double diff = (Math.abs(lastForIndex.getScore() - next.getScore()));
							if (diff > shardTolerance) {
								String msg = "Result set did not return the most relevant documents for index <" + indexName + "> with shard tolerance <"
										+ shardTolerance + ">\n";
								msg += "    Last for index from shard <" + lastForIndex.getShard() + "> has score <" + lastForIndex.getScore() + ">\n";
								msg += "    Next for shard <" + next.getShard() + "> has score <" + next.getScore() + ">\n";
								msg += "    Last for shards: \n";
								msg += "      " + Arrays.toString(lastForShardArr) + "\n";
								msg += "    Results: \n";
								msg += "      " + results + "\n";
								msg += "    If this happens frequently increase requestFactor, minShardRequest, or shardTolerance\n";
								msg += "    Retrying with full request.\n";
								LOG.error(msg);

								isShort = true;
								break outside;
							}
						}
					}
				}
			}

		}
		return results;
	}

	/**
	 * A shard is asked for a share of the page, so a shard that holds more than its share stops early. The order check in mergeResults
	 * only sees that when the held back hit sorts before the last hit of the page. Tied hits, such as a term list with no sort, put it after.
	 */
	private boolean isPageMissingHeldBackHits(int resultsSize) {
		if (resultsSize >= pageLimit) {
			return false;
		}
		for (ShardQueryResponse sr : shardResponses) {
			if (sr.hasNext()) {
				LOG.info("Page has {} of {} requested hits and shard {} of index {} has more. Retrying with full request.", resultsSize, pageLimit,
						sr.getShardNumber(), sr.getIndexName());
				return true;
			}
		}
		return false;
	}

	private HashMap<String, FieldConfig.FieldType> createSortTypeMap(List<FieldSort> fieldSortList) throws Exception {
		HashMap<String, FieldConfig.FieldType> sortTypeMap = new HashMap<>();

		for (FieldSort fieldSort : fieldSortList) {
			String sortField = fieldSort.getSortField();

			for (ZuliaIndex index : indexes) {
				FieldConfig.FieldType currentSortType = sortTypeMap.get(sortField);

				FieldConfig.FieldType indexSortType;
				if (GeoDistUtil.isGeoDist(sortField)) {
					indexSortType = FieldConfig.FieldType.GEO_POINT;
				}
				else {
					SortFieldInfo sortFieldInfo = index.getSortFieldType(sortField);
					indexSortType = sortFieldInfo.getFieldType();
				}

				if (currentSortType == null) {
					sortTypeMap.put(sortField, indexSortType);
				}
				else {
					if (!currentSortType.equals(indexSortType)) {
						String message = "Sort fields must be defined the same in all indexes searched in a single query.  Cannot sort on field " + sortField
								+ ": found type: " + currentSortType + " then type: " + indexSortType;
						LOG.error(message);
						throw new Exception(message);
					}
				}
			}
		}

		return sortTypeMap;
	}

	private LastResult createLastResult(Map<String, ScoredResult[]> lastIndexResultMap) {
		LastResult.Builder newLastResultBuilder = LastResult.newBuilder();
		for (Map.Entry<String, ScoredResult[]> entry : lastIndexResultMap.entrySet()) {
			String indexName = entry.getKey();
			ScoredResult[] lastForShardArr = entry.getValue();
			int numberOfShards = indexToShardCount.get(indexName);
			List<ScoredResult> indexList = new ArrayList<>();
			for (int shard = 0; shard < numberOfShards; shard++) {
				if (lastForShardArr[shard] != null) {
					ScoredResult.Builder minimalSR = ScoredResult.newBuilder(lastForShardArr[shard]).clearUniqueId().clearIndexName().clearResultIndex()
							.clearTimestamp().clearResultDocument();
					indexList.add(minimalSR.build());
				}
			}
			if (!indexList.isEmpty()) {
				LastIndexResult lastIndexResult = LastIndexResult.newBuilder().addAllLastForShard(indexList).setIndexName(indexName).build();
				newLastResultBuilder.addLastIndexResult(lastIndexResult);
			}
		}
		return newLastResultBuilder.build();
	}

	private Map<String, ScoredResult[]> createLastIndexResultMapWithPreviousLastResults() {
		Map<String, ScoredResult[]> lastIndexResultMap = new HashMap<>();

		for (String indexName : indexToShardQueryResponseMap.keySet()) {
			lastIndexResultMap.put(indexName, new ScoredResult[indexToShardCount.get(indexName)]);
		}

		for (LastIndexResult lir : lastResult.getLastIndexResultList()) {
			ScoredResult[] lastForShardArr = lastIndexResultMap.get(lir.getIndexName());
			// initialize with last results
			for (ScoredResult sr : lir.getLastForShardList()) {
				lastForShardArr[sr.getShard()] = sr;
			}
		}
		return lastIndexResultMap;
	}

	public boolean isShort() {
		return isShort;
	}

}
