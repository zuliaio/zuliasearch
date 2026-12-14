package io.zulia.server.rest.controllers;

import com.google.common.base.Joiner;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import io.micronaut.context.annotation.Parameter;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.io.Writable;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.MediaType;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.http.hateoas.JsonError;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.zulia.ZuliaFieldConstants;
import io.zulia.ZuliaRESTConstants;
import io.zulia.rest.dto.AnalysisDTO;
import io.zulia.rest.dto.DistinctCountDTO;
import io.zulia.rest.dto.FacetsDTO;
import io.zulia.rest.dto.HighlightDTO;
import io.zulia.rest.dto.ScoredResultDTO;
import io.zulia.rest.dto.SearchResultsDTO;
import io.zulia.rest.dto.TermDTO;
import io.zulia.server.exceptions.WrappedCheckedException;
import io.zulia.server.index.ZuliaIndexManager;
import io.zulia.server.node.ZuliaNode;
import io.zulia.util.CursorHelper;
import io.zulia.util.ResultHelper;
import io.zulia.util.document.DocumentHelper;
import org.bson.Document;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Writer;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.zulia.message.ZuliaBase.Similarity;
import static io.zulia.message.ZuliaQuery.*;
import static io.zulia.message.ZuliaServiceOuterClass.QueryRequest;
import static io.zulia.message.ZuliaServiceOuterClass.QueryResponse;

/**
 * Created by Payam Meyer on 8/7/17.
 *
 * @author pmeyer
 */
@Controller(ZuliaRESTConstants.QUERY_URL)
@Tag(name = "Query")
@ApiResponses({ @ApiResponse(responseCode = "400", content = { @Content(schema = @Schema(implementation = JsonError.class)) }),
		@ApiResponse(responseCode = "500", content = { @Content(schema = @Schema(implementation = JsonError.class)) }),
		@ApiResponse(responseCode = "503", content = { @Content(schema = @Schema(implementation = JsonError.class)) }) })
@ExecuteOn(TaskExecutors.VIRTUAL)
public class QueryController {

	private final static Logger LOG = LoggerFactory.getLogger(QueryController.class);
	private final ZuliaNode zuliaNode;

	public QueryController(ZuliaNode zuliaNode) {
		this.zuliaNode = zuliaNode;
	}

	@Get
	@Produces(ZuliaRESTConstants.UTF8_JSON)
	@Operation(summary = "Search documents", description = "Executes a query against one or more indexes and returns matching documents with optional facets, highlights, and analysis")
	public SearchResultsDTO get(
			@io.swagger.v3.oas.annotations.Parameter(description = "Index name(s) to search", required = true) @QueryValue(ZuliaRESTConstants.INDEX) List<String> indexName,
			@io.swagger.v3.oas.annotations.Parameter(description = "Query string in Lucene syntax") @QueryValue(value = ZuliaRESTConstants.QUERY, defaultValue = "*:*") String query,
			@io.swagger.v3.oas.annotations.Parameter(description = "Query fields to search against") @Nullable @QueryValue(ZuliaRESTConstants.QUERY_FIELD) List<String> queryFields,
			@io.swagger.v3.oas.annotations.Parameter(description = "Filter queries (non-scoring)") @Nullable @QueryValue(ZuliaRESTConstants.FILTER_QUERY) List<String> filterQueries,
			@io.swagger.v3.oas.annotations.Parameter(description = "Query as JSON (protobuf Query message format)") @Nullable @QueryValue(ZuliaRESTConstants.QUERY_JSON) List<String> queryJsonList,
			@io.swagger.v3.oas.annotations.Parameter(description = "Fields to return in results. Prefix with - to exclude a field.") @Nullable @QueryValue(ZuliaRESTConstants.FIELDS) List<String> fields,
			@io.swagger.v3.oas.annotations.Parameter(description = "Whether to fetch full documents") @QueryValue(value = ZuliaRESTConstants.FETCH, defaultValue = "true") Boolean fetch,
			@io.swagger.v3.oas.annotations.Parameter(description = "Number of results to return") @QueryValue(value = ZuliaRESTConstants.ROWS, defaultValue = "0") Integer rows,
			@io.swagger.v3.oas.annotations.Parameter(description = "Facet fields to compute counts for (field or field:maxCount (-1 for no limit))") @Nullable @QueryValue(ZuliaRESTConstants.FACET) List<String> facet,
			@io.swagger.v3.oas.annotations.Parameter(description = "Sortable fields to count distinct values for over all matching documents (field or field:maxGroupsPerShard)")
			@Nullable @QueryValue(ZuliaRESTConstants.DISTINCT_COUNT) List<String> distinctCount,
			@io.swagger.v3.oas.annotations.Parameter(description = "Drill-down facet filters (field:value)") @Nullable @QueryValue(ZuliaRESTConstants.DRILL_DOWN) List<String> drillDowns,
			@io.swagger.v3.oas.annotations.Parameter(description = "Default boolean operator (AND or OR)") @Nullable @QueryValue(ZuliaRESTConstants.DEFAULT_OP) String defaultOperator,
			@io.swagger.v3.oas.annotations.Parameter(description = "Sort fields (field or field:ASC/DESC)") @Nullable @QueryValue(ZuliaRESTConstants.SORT) List<String> sort,
			@io.swagger.v3.oas.annotations.Parameter(description = "Minimum number of optional clauses that must match") @Nullable @QueryValue(ZuliaRESTConstants.MIN_MATCH) Integer mm,
			@io.swagger.v3.oas.annotations.Parameter(description = "Field similarity override (field:bm25|constant|tf|tfidf)") @Nullable @QueryValue(ZuliaRESTConstants.SIMILARITY) List<String> similarity,
			@io.swagger.v3.oas.annotations.Parameter(description = "Enable debug mode to return query explanation") @QueryValue(value = ZuliaRESTConstants.DEBUG, defaultValue = "false") Boolean debug,
			@io.swagger.v3.oas.annotations.Parameter(description = "If true, bypass query caching") @QueryValue(value = ZuliaRESTConstants.DONT_CACHE, defaultValue = "true") Boolean dontCache,
			@io.swagger.v3.oas.annotations.Parameter(description = "Starting offset for pagination") @Nullable @QueryValue(ZuliaRESTConstants.START) Integer start,
			@io.swagger.v3.oas.annotations.Parameter(description = "Fields to highlight") @Nullable @QueryValue(ZuliaRESTConstants.HIGHLIGHT) List<String> highlightList,
			@io.swagger.v3.oas.annotations.Parameter(description = "Highlight configuration as JSON (protobuf HighlightRequest format)") @Nullable @QueryValue(ZuliaRESTConstants.HIGHLIGHT_JSON) List<String> highlightJsonList,
			@io.swagger.v3.oas.annotations.Parameter(description = "Analysis configuration as JSON (protobuf AnalysisRequest format)") @Nullable @QueryValue(ZuliaRESTConstants.ANALYZE_JSON) List<String> analyzeJsonList,
			@io.swagger.v3.oas.annotations.Parameter(description = "Cursor for deep pagination. Use '0' to start, then pass the returned cursor value.") @Nullable @QueryValue(ZuliaRESTConstants.CURSOR) String cursor,
			@io.swagger.v3.oas.annotations.Parameter(description = "Truncate long field values in response") @QueryValue(value = ZuliaRESTConstants.TRUNCATE, defaultValue = "false") Boolean truncate,
			@io.swagger.v3.oas.annotations.Parameter(description = "If true, force a commit before searching to ensure all recent changes are visible") @Nullable @QueryValue(ZuliaRESTConstants.REALTIME) Boolean realtime,
			@io.swagger.v3.oas.annotations.Parameter(description = "Number of concurrent shard queries") @Nullable @QueryValue(ZuliaRESTConstants.CONCURRENCY) Integer concurrency)
			throws Exception {

		ZuliaIndexManager indexManager = zuliaNode.getIndexManager();

		QueryRequest.Builder qrBuilder = buildQueryRequest(indexName, query, queryFields, filterQueries, queryJsonList, fields, fetch, rows, facet,
				distinctCount, drillDowns, defaultOperator, sort, mm, similarity, debug, dontCache, start, highlightList, highlightJsonList, analyzeJsonList,
				cursor, realtime,
				concurrency);
		QueryResponse qr = indexManager.query(qrBuilder.build());
		return getJsonResponse(qr, cursor != null, qrBuilder.getSortRequest(), truncate);

	}

	@Get("/csv")
	@Produces(ZuliaRESTConstants.UTF8_CSV)
	@Operation(summary = "Export search results as CSV", description = "Executes a query and returns results as a CSV download. Supports batch mode for large exports using cursor-based pagination.  Fields are required.")
	public HttpResponse<?> getCSV(@QueryValue(ZuliaRESTConstants.INDEX) List<String> indexName,
			@QueryValue(value = ZuliaRESTConstants.QUERY, defaultValue = "*:*") String query,
			@Nullable @QueryValue(ZuliaRESTConstants.QUERY_FIELD) List<String> queryFields,
			@Nullable @QueryValue(ZuliaRESTConstants.FILTER_QUERY) List<String> filterQueries,
			@Nullable @QueryValue(ZuliaRESTConstants.QUERY_JSON) List<String> queryJsonList,
			@Nullable @QueryValue(ZuliaRESTConstants.FIELDS) List<String> fields,
			@QueryValue(value = ZuliaRESTConstants.FETCH, defaultValue = "true") Boolean fetch,
			@QueryValue(value = ZuliaRESTConstants.ROWS, defaultValue = "0") Integer rows, @Nullable @QueryValue(ZuliaRESTConstants.FACET) List<String> facet,
			@Nullable @QueryValue(ZuliaRESTConstants.DRILL_DOWN) List<String> drillDowns,
			@Nullable @QueryValue(ZuliaRESTConstants.DEFAULT_OP) String defaultOperator, @Nullable @QueryValue(ZuliaRESTConstants.SORT) List<String> sort,
			@Nullable @QueryValue(ZuliaRESTConstants.MIN_MATCH) Integer mm, @Nullable @QueryValue(ZuliaRESTConstants.SIMILARITY) List<String> similarity,
			@QueryValue(value = ZuliaRESTConstants.DEBUG, defaultValue = "false") Boolean debug,
			@QueryValue(value = ZuliaRESTConstants.DONT_CACHE, defaultValue = "true") Boolean dontCache,
			@Nullable @QueryValue(ZuliaRESTConstants.START) Integer start, @Nullable @QueryValue(ZuliaRESTConstants.HIGHLIGHT) List<String> highlightList,
			@Nullable @QueryValue(ZuliaRESTConstants.HIGHLIGHT_JSON) List<String> highlightJsonList,
			@Nullable @QueryValue(ZuliaRESTConstants.ANALYZE_JSON) List<String> analyzeJsonList,
			@QueryValue(value = ZuliaRESTConstants.BATCH, defaultValue = "false") Boolean batch,
			@QueryValue(value = ZuliaRESTConstants.BATCH_SIZE, defaultValue = "500") Integer batchSize,
			@Nullable @QueryValue(ZuliaRESTConstants.CURSOR) String cursor, @Nullable @QueryValue(ZuliaRESTConstants.REALTIME) Boolean realtime,
			@Nullable @QueryValue(ZuliaRESTConstants.CONCURRENCY) Integer concurrency) throws Exception {

		ZuliaIndexManager indexManager = zuliaNode.getIndexManager();

		QueryRequest.Builder qrBuilder = buildQueryRequest(indexName, query, queryFields, filterQueries, queryJsonList, fields, fetch, rows, facet, null,
				drillDowns, defaultOperator, sort, mm, similarity, debug, dontCache, start, highlightList, highlightJsonList, analyzeJsonList, cursor, realtime,
				concurrency);

		LocalDateTime now = LocalDateTime.now();
		DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd-H-mm-ss");
		String fileName = "ZuliaDownload_" + Joiner.on("-").join(indexName) + "_" + now.format(formatter) + ".csv";
		if (fields != null && !fields.isEmpty()) {
			if (batch) {
				if (!fetch) {
					throw new IllegalArgumentException("Batch CSV export needs fetched documents but fetch=false was given.  Expecting fetch=true or no fetch parameter");
				}
				return getBatchStream(fields, batchSize, qrBuilder, indexManager, fileName);
			}
			else {
				QueryResponse qr = indexManager.query(qrBuilder.build());
				String response = getCSVDocumentResponse(fields, qr);
				return HttpResponse.ok(response).header("Content-Disposition", "attachment; filename=" + fileName)
						.contentType(MediaType.APPLICATION_OCTET_STREAM);
			}
		}
		else {
			throw new IllegalArgumentException("Please specify fields to be exported i.e. fl=title&fl=abstract");
		}
	}

	@Get("/facet")
	@Produces(ZuliaRESTConstants.UTF8_CSV)
	@Operation(summary = "Export facet counts as CSV", description = "Executes a query and returns facet counts as CSV with columns: facetName, facetKey, facetValue")
	public HttpResponse<?> getFacets(@QueryValue(ZuliaRESTConstants.INDEX) List<String> indexName,
			@QueryValue(value = ZuliaRESTConstants.QUERY, defaultValue = "*:*") String query,
			@Nullable @QueryValue(ZuliaRESTConstants.QUERY_FIELD) List<String> queryFields,
			@Nullable @QueryValue(ZuliaRESTConstants.FILTER_QUERY) List<String> filterQueries,
			@Nullable @QueryValue(ZuliaRESTConstants.QUERY_JSON) List<String> queryJsonList,
			@Nullable @QueryValue(ZuliaRESTConstants.FIELDS) List<String> fields, @Nullable @QueryValue(ZuliaRESTConstants.FACET) List<String> facet,
			@Nullable @QueryValue(ZuliaRESTConstants.DRILL_DOWN) List<String> drillDowns,
			@Nullable @QueryValue(ZuliaRESTConstants.DEFAULT_OP) String defaultOperator, @Nullable @QueryValue(ZuliaRESTConstants.SORT) List<String> sort,
			@Nullable @QueryValue(ZuliaRESTConstants.MIN_MATCH) Integer mm, @QueryValue(value = ZuliaRESTConstants.DEBUG, defaultValue = "false") Boolean debug,
			@Nullable @QueryValue(ZuliaRESTConstants.START) Integer start, @Nullable @QueryValue(ZuliaRESTConstants.CURSOR) String cursor,
			@Nullable @QueryValue(ZuliaRESTConstants.REALTIME) Boolean realtime, @Nullable @QueryValue(ZuliaRESTConstants.CONCURRENCY) Integer concurrency)
			throws Exception {

		ZuliaIndexManager indexManager = zuliaNode.getIndexManager();

		QueryRequest.Builder qrBuilder = buildQueryRequest(indexName, query, queryFields, filterQueries, queryJsonList, fields, null, 0, facet, null,
				drillDowns,
				defaultOperator, sort, mm, null, debug, null, start, null, null, null, cursor, realtime, concurrency);

		if (facet != null && !facet.isEmpty()) {
			String response = getFacetCSV(indexManager, qrBuilder);
			return HttpResponse.ok(response);
		}
		else {
			throw new IllegalArgumentException("Please specify facets to be exported i.e. facet=issn&facet=pubYear");
		}
	}

	private MutableHttpResponse<Writable> getBatchStream(List<String> fields, Integer batchSize, QueryRequest.Builder qrBuilder, ZuliaIndexManager indexManager,
			String fileName) {
		qrBuilder.setAmount(batchSize);

		Writable writable = output -> {
			try {
				QueryResponse qr = indexManager.query(qrBuilder.build());
				// start applies to the first page only, later pages resume from the last result
				qrBuilder.clearStart();

				String header = buildHeaderForCSV(fields);
				output.write(header);
				output.flush();

				int count = 0;

				while (!qr.getResultsList().isEmpty()) {
					for (ScoredResult scoredResult : qr.getResultsList()) {
						Document doc = ResultHelper.getDocumentFromScoredResult(scoredResult);
						appendDocument(fields, null, output, doc);

						count++;
						if (count % 1000 == 0) {
							LOG.info("Docs processed so far: {}", count);
						}
					}

					qrBuilder.setLastResult(qr.getLastResult());
					qr = indexManager.query(qrBuilder.build());

				}
			}
			catch (Exception e) {
				throw new WrappedCheckedException(e);
			}
		};

		return HttpResponse.ok(writable).header("Content-Disposition", "attachment; filename=" + fileName).contentType(MediaType.APPLICATION_OCTET_STREAM);
	}

	@NotNull
	private static String getFacetCSV(ZuliaIndexManager indexManager, QueryRequest.Builder qrBuilder) throws Exception {
		QueryResponse qr = indexManager.query(qrBuilder.build());

		StringBuilder response = new StringBuilder();
		response.append("facetName,facetKey,facetValue\n");

		for (FacetGroup facetGroup : qr.getFacetGroupList()) {
			for (FacetCount facetCount : facetGroup.getFacetCountList()) {
				response.append(facetGroup.getCountRequest().getFacetField().getLabel());
				response.append(",");
				response.append("\"").append(facetCount.getFacet()).append("\"");
				response.append(",");
				response.append(Long.valueOf(facetCount.getCount()));
				response.append("\n");
			}

		}
		return response.toString();
	}

	@NotNull
	private static QueryRequest.Builder buildQueryRequest(List<String> indexName, String query, List<String> queryFields, List<String> filterQueries,
			List<String> queryJsonList, List<String> fields, Boolean fetch, Integer rows, List<String> facet, List<String> distinctCount,
			List<String> drillDowns, String defaultOperator, List<String> sort, Integer mm, List<String> similarity, Boolean debug, Boolean dontCache,
			Integer start, List<String> highlightList,
			List<String> highlightJsonList, List<String> analyzeJsonList, String cursor, Boolean realtime, Integer concurrency) {
		QueryRequest.Builder qrBuilder = QueryRequest.newBuilder().addAllIndex(indexName);
		if (cursor != null) {
			if (!cursor.equals("0")) {
				try {
					qrBuilder.setLastResult(CursorHelper.getLastResultFromCursor(cursor));
				}
				catch (RuntimeException e) {
					throw new IllegalArgumentException("Invalid cursor <" + cursor + ">.  Expecting 0 or the cursor returned with the previous page", e);
				}
			}
			if (sort == null || sort.isEmpty()) {
				throw new IllegalArgumentException("Sort on unique value or value combination is required to use a cursor (i.e. id or title,id)");
			}
		}

		if (realtime != null) {
			qrBuilder.setRealtime(realtime);
		}

		if (concurrency != null) {
			qrBuilder.setConcurrency(concurrency);
		}

		if (debug != null) {
			qrBuilder.setDebug(debug);
		}

		if (start != null) {
			qrBuilder.setStart(start);
		}

		if (dontCache != null) {
			qrBuilder.setDontCache(dontCache);
		}

		Query.Builder mainQueryBuilder = Query.newBuilder();
		if (query != null) {
			mainQueryBuilder.setQ(query);
		}
		if (mm != null) {
			mainQueryBuilder.setMm(mm);
		}
		if (queryFields != null) {
			mainQueryBuilder.addAllQf(queryFields);
		}
		if (defaultOperator != null) {
			if (defaultOperator.equalsIgnoreCase(ZuliaRESTConstants.AND)) {
				mainQueryBuilder.setDefaultOp(Query.Operator.AND);
			}
			else if (defaultOperator.equalsIgnoreCase(ZuliaRESTConstants.OR)) {
				mainQueryBuilder.setDefaultOp(Query.Operator.OR);
			}
			else {
				throw new IllegalArgumentException("Invalid default operator " + defaultOperator);
			}
		}
		mainQueryBuilder.setQueryType(Query.QueryType.SCORE_MUST);

		qrBuilder.addQuery(mainQueryBuilder);

		if (similarity != null) {
			for (String sim : similarity) {
				if (sim.contains(":")) {
					int i = sim.indexOf(":");
					String field = sim.substring(0, i);
					String simType = sim.substring(i + 1);

					FieldSimilarity.Builder fieldSimilarity = FieldSimilarity.newBuilder();
					fieldSimilarity.setField(field);

					if (simType.equalsIgnoreCase("bm25")) {
						fieldSimilarity.setSimilarity(Similarity.BM25);
					}
					else if (simType.equalsIgnoreCase("constant")) {
						fieldSimilarity.setSimilarity(Similarity.CONSTANT);
					}
					else if (simType.equalsIgnoreCase("tf")) {
						fieldSimilarity.setSimilarity(Similarity.TF);
					}
					else if (simType.equalsIgnoreCase("tfidf")) {
						fieldSimilarity.setSimilarity(Similarity.TFIDF);
					}
					else {
						throw new IllegalArgumentException("Unknown similarity type " + simType);
					}

					qrBuilder.addFieldSimilarity(fieldSimilarity);
				}
				else {
					throw new IllegalArgumentException("Similarity " + sim + " should be in the form field:simType");
				}
			}
		}

		if (filterQueries != null) {
			for (String filterQuery : filterQueries) {
				Query filterQueryBuilder = Query.newBuilder().setQ(filterQuery).setQueryType(Query.QueryType.FILTER).build();
				qrBuilder.addQuery(filterQueryBuilder);
			}
		}

		if (queryJsonList != null) {
			for (String queryJson : queryJsonList) {
				try {
					Query.Builder subQueryBuilder = Query.newBuilder();
					JsonFormat.parser().merge(queryJson, subQueryBuilder);
					qrBuilder.addQuery(subQueryBuilder);
				}
				catch (InvalidProtocolBufferException e) {
					throw new IllegalArgumentException("Failed to parse query json: " + e.getClass().getSimpleName() + ":" + e.getMessage());
				}
			}
		}

		if (highlightList != null) {
			for (String hl : highlightList) {
				HighlightRequest highlightRequest = HighlightRequest.newBuilder().setField(hl).build();
				qrBuilder.addHighlightRequest(highlightRequest);
			}
		}

		if (highlightJsonList != null) {
			for (String hlJson : highlightJsonList) {
				try {
					HighlightRequest.Builder hlBuilder = HighlightRequest.newBuilder();
					JsonFormat.parser().merge(hlJson, hlBuilder);
					qrBuilder.addHighlightRequest(hlBuilder);
				}
				catch (InvalidProtocolBufferException e) {
					throw new IllegalArgumentException("Failed to parse highlight json: " + e.getClass().getSimpleName() + ":" + e.getMessage());
				}
			}
		}

		if (analyzeJsonList != null) {
			for (String alJson : analyzeJsonList) {
				try {
					AnalysisRequest.Builder analyzeRequestBuilder = AnalysisRequest.newBuilder();
					JsonFormat.parser().merge(alJson, analyzeRequestBuilder);
					qrBuilder.addAnalysisRequest(analyzeRequestBuilder);
				}
				catch (InvalidProtocolBufferException e) {
					throw new IllegalArgumentException("Failed to parse analyzer json: " + e.getClass().getSimpleName() + ":" + e.getMessage());
				}
			}
		}

		if (fields != null) {
			for (String field : fields) {
				if (field.startsWith("-")) {
					qrBuilder.addDocumentMaskedFields(field.substring(1));
				}
				else {
					qrBuilder.addDocumentFields(field);
				}
			}
		}

		qrBuilder.setResultFetchType(FetchType.FULL);
		if (fetch != null && !fetch) {
			qrBuilder.setResultFetchType(FetchType.NONE);
		}

		FacetRequest.Builder frBuilder = FacetRequest.newBuilder();
		if (facet != null) {
			for (String f : facet) {
				Integer count = null;
				if (f.contains(":")) {
					String countString = f.substring(f.indexOf(":") + 1);
					f = f.substring(0, f.indexOf(":"));
					try {
						count = Integer.parseInt(countString);
					}
					catch (Exception e) {
						throw new IllegalArgumentException("Invalid facet count " + countString + " for facet " + f);
					}
				}

				CountRequest.Builder countBuilder = CountRequest.newBuilder();
				Facet zuliaFacet = Facet.newBuilder().setLabel(f).build();
				CountRequest.Builder facetBuilder = countBuilder.setFacetField(zuliaFacet);
				if (count != null) {
					facetBuilder.setMaxFacets(count);
				}

				frBuilder.addCountRequest(facetBuilder);
			}
		}

		if (drillDowns != null && !drillDowns.isEmpty()) {

			Map<String, Set<String>> labelToValues = new HashMap<>();

			for (String drillDown : drillDowns) {
				if (drillDown.contains(":")) {
					String field = drillDown.substring(0, drillDown.indexOf(":"));
					String value = drillDown.substring(drillDown.indexOf(":") + 1);
					labelToValues.computeIfAbsent(field, s -> new HashSet<>()).add(value);
				}
				else {
					throw new IllegalArgumentException("Drill down <" + drillDown + "> should be in the form field:value");
				}
			}

			for (String label : labelToValues.keySet()) {
				Set<String> values = labelToValues.get(label);
				List<Facet> facetValues = values.stream().map(s -> Facet.newBuilder().setValue(s).build()).toList();
				frBuilder.addDrillDown(DrillDown.newBuilder().setLabel(label).addAllFacetValue(facetValues));
			}

		}

		qrBuilder.setFacetRequest(frBuilder);

		if (distinctCount != null) {
			for (String distinctCountField : distinctCount) {
				DistinctCountRequest.Builder distinctCountRequest = DistinctCountRequest.newBuilder();
				int separator = distinctCountField.indexOf(':');
				if (separator >= 0) {
					String maxGroups = distinctCountField.substring(separator + 1);
					distinctCountField = distinctCountField.substring(0, separator);
					int parsed;
					try {
						parsed = Integer.parseInt(maxGroups);
					}
					catch (NumberFormatException e) {
						throw new IllegalArgumentException(
								"Invalid max groups per shard <" + maxGroups + "> for distinct count field <" + distinctCountField + ">. Expecting an integer");
					}
					if (parsed < 0) {
						throw new IllegalArgumentException("Max groups per shard <" + maxGroups + "> for distinct count field <" + distinctCountField
								+ "> must be 0 for the default or positive");
					}
					distinctCountRequest.setMaxGroupsPerShard(parsed);
				}
				distinctCountRequest.setField(distinctCountField);
				qrBuilder.addDistinctCount(distinctCountRequest);
			}
		}

		if (sort != null) {
			SortRequest.Builder sortRequest = SortRequest.newBuilder();
			for (String sortField : sort) {

				FieldSort.Builder fieldSort = FieldSort.newBuilder();
				if (sortField.contains(":")) {
					String sortDir = sortField.substring(sortField.indexOf(":") + 1);
					sortField = sortField.substring(0, sortField.indexOf(":"));

					if ("-1".equals(sortDir) || ZuliaRESTConstants.DESC.equalsIgnoreCase(sortDir)) {
						fieldSort.setDirection(FieldSort.Direction.DESCENDING);
					}
					else if ("1".equals(sortDir) || ZuliaRESTConstants.ASC.equalsIgnoreCase(sortDir)) {
						fieldSort.setDirection(FieldSort.Direction.ASCENDING);
					}
					else {
						throw new IllegalArgumentException(
								"Invalid sort direction <" + sortDir + "> for field <" + sortField + ">.  Expecting -1/1 or DESC/ASC");
					}
				}
				fieldSort.setSortField(sortField);
				sortRequest.addFieldSort(fieldSort);
			}
			qrBuilder.setSortRequest(sortRequest);
		}
		qrBuilder.setAmount(rows);
		return qrBuilder;
	}

	private String buildHeaderForCSV(@Parameter(ZuliaRESTConstants.FIELDS) List<String> fields) {

		StringBuilder headerBuilder = new StringBuilder();
		fields.stream().filter(field -> !field.startsWith("-")).forEach(field -> headerBuilder.append(field).append(","));
		String headerOutput = headerBuilder.toString();
		return headerOutput.substring(0, headerOutput.length() - 1) + "\n";

	}

	private SearchResultsDTO getJsonResponse(QueryResponse qr, boolean cursor, SortRequest sortRequest, boolean truncate) {

		SearchResultsDTO searchResultsDTO = new SearchResultsDTO();
		searchResultsDTO.setTotalHits(qr.getTotalHits());

		if (cursor) {
			// the unique sorted cursor drops the score, which a score sort needs to resume across shards
			boolean scoreSort = sortRequest.getFieldSortList().stream().anyMatch(fieldSort -> ZuliaFieldConstants.SCORE_FIELD.equals(fieldSort.getSortField()));
			if (scoreSort) {
				searchResultsDTO.setCursor(CursorHelper.getStaticIndexCursor(qr.getLastResult()));
			}
			else {
				searchResultsDTO.setCursor(CursorHelper.getUniqueSortedCursor(qr.getLastResult()));
			}
		}

		if (!qr.getAnalysisResultList().isEmpty()) {
			List<AnalysisDTO> analysis = new ArrayList<>();
			for (AnalysisResult analysisResult : qr.getAnalysisResultList()) {
				AnalysisDTO analysisDTO = new AnalysisDTO(analysisResult.getAnalysisRequest().getField(),
						analysisResult.getTermsList().stream().map(TermDTO::fromTerm).toList());
				analysis.add(analysisDTO);
			}
			searchResultsDTO.setAnalysis(analysis);
		}

		if (!qr.getResultsList().isEmpty()) {
			List<ScoredResultDTO> results = new ArrayList<>();

			for (ScoredResult sr : qr.getResultsList()) {
				ScoredResultDTO scoredResultDTO = new ScoredResultDTO();
				scoredResultDTO.setId(sr.getUniqueId());
				if (!Double.isNaN(sr.getScore())) {
					scoredResultDTO.setScore(sr.getScore());
				}

				scoredResultDTO.setShard(sr.getShard());

				scoredResultDTO.setIndexName(sr.getIndexName());

				if (sr.hasResultDocument()) {
					Document document = ResultHelper.getDocumentFromResultDocument(sr.getResultDocument());
					if (document != null) {
						if (truncate) {
							truncateDocumentValues(document);
						}
						scoredResultDTO.setDocument(document);
					}
				}

				if (sr.getHighlightResultCount() > 0) {
					List<HighlightDTO> highlights = sr.getHighlightResultList().stream().map(HighlightDTO::fromHighlightResult).toList();
					scoredResultDTO.setHighlights(highlights);
				}

				if (sr.getAnalysisResultCount() > 0) {
					List<AnalysisDTO> analysis = sr.getAnalysisResultList().stream().map(AnalysisDTO::fromAnalysisResult).toList();
					searchResultsDTO.setAnalysis(analysis);
				}

				results.add(scoredResultDTO);
			}

			searchResultsDTO.setResults(results);
		}

		if (!qr.getFacetGroupList().isEmpty()) {

			List<FacetsDTO> facets = qr.getFacetGroupList().stream().map(FacetsDTO::fromFacetGroup).toList();
			searchResultsDTO.setFacets(facets);
		}

		if (!qr.getDistinctCountList().isEmpty()) {
			searchResultsDTO.setDistinctCounts(qr.getDistinctCountList().stream().map(DistinctCountDTO::fromDistinctCount).toList());
		}

		return searchResultsDTO;
	}

	private void truncateDocumentValues(Document document) {
		for (String key : document.keySet()) {
			Object documentValueForKey = document.get(key);
			if (documentValueForKey instanceof Document value) {
				truncateDocumentValues(value);
			}
			else if (documentValueForKey instanceof String value) {
				if (value.length() > 750) {
					document.put(key, value.substring(0, 750) + "...[truncated]");
				}
			}
			else if (documentValueForKey instanceof List<?> o) {
				if (!o.isEmpty()) {
					if (o.getFirst() instanceof Document) {
						for (Object oDoc : o) {
							Document subDoc = (Document) oDoc;
							for (String subKey : subDoc.keySet()) {
								Object subValue = subDoc.get(subKey);
								if (subValue instanceof List) {
									if (!((List<?>) subValue).isEmpty()) {
										if (((List<?>) subValue).getFirst() instanceof String) {
											if (((List<String>) subValue).size() > 10) {
												List<String> value = ((List<String>) subValue).subList(0, 10);
												value.add("...[truncated]");
												subDoc.put(subKey, value);
											}
										}
									}
								}
							}
						}
					}
					else if (o.size() > 10 && o.getFirst() instanceof String) {
						List<String> value = ((List<String>) o).subList(0, 10);
						value.add("list truncated for UI");
						document.put(key, value);
					}
				}
			}
		}
	}

	private String getCSVDocumentResponse(List<String> fields, QueryResponse qr) throws Exception {
		StringBuilder responseBuilder = new StringBuilder();

		// headersBuilder
		String header = buildHeaderForCSV(fields);
		responseBuilder.append(header);

		// records
		qr.getResultsList().stream().filter(ScoredResult::hasResultDocument).forEach(sr -> {
			Document document = ResultHelper.getDocumentFromResultDocument(sr.getResultDocument());
			try {
				// a row is added only once it is complete so a failed row leaves nothing behind
				StringBuilder rowBuilder = new StringBuilder();
				appendDocument(fields, rowBuilder, null, document);
				responseBuilder.append(rowBuilder);
			}
			catch (Exception e) {
				LOG.error(e.getMessage(), e);
			}
		});

		return responseBuilder.toString();
	}

	private void appendDocument(List<String> fields, StringBuilder responseBuilder, Writer outputStream, Document document) throws Exception {
		int i = 0;
		if (responseBuilder == null) {
			responseBuilder = new StringBuilder();
		}
		for (String field : fields) {
			Object obj = DocumentHelper.getValueFromMongoDocument(document, field);
			if (obj != null) {
				switch (obj) {
					case List<?> list -> {
						if (!list.isEmpty()) {
							responseBuilder.append("\"");

							boolean first = true;
							for (Object o : list) {

								if (first) {
									first = false;
								}
								else {
									responseBuilder.append(";");
								}

								if (o instanceof String str) {
									// the list is already inside one pair of quotes, so only double the inner quotes
									responseBuilder.append(str.replace("\"", "\"\""));
								}
								else if (o instanceof Document doc) {
									responseBuilder.append(doc.toJson().replace("\"", "\"\""));
								}
								else {
									responseBuilder.append(o.toString().replace("\"", "\"\""));
								}
							}
							responseBuilder.append("\"");
						}
					}
					case Date d -> responseBuilder.append(d);
					case Number n -> responseBuilder.append(n);
					case Boolean bool -> responseBuilder.append(bool);
					case Document doc -> {
						responseBuilder.append("\"");
						responseBuilder.append((doc).toJson().replace("\"", "\"\""));
						responseBuilder.append("\"");
					}
					case String string -> {
						responseBuilder.append(CSVUtil.quoteForCSV(string));
					}
					default -> {

					}
				}

			}

			i++;

			if (i < fields.size()) {
				responseBuilder.append(",");
			}

		}
		responseBuilder.append("\n");

		if (outputStream != null) {
			outputStream.write(responseBuilder.toString());
			outputStream.flush();
		}
	}

}