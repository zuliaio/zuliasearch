package io.zulia.server.index;

import io.zulia.message.ZuliaQuery;
import io.zulia.message.ZuliaQuery.Facet;
import io.zulia.message.ZuliaQuery.FacetRequest;
import io.zulia.server.config.ServerIndexConfig;

import java.util.List;

public final class FacetRequestValidator {

	private FacetRequestValidator() {
	}

	public static void validate(FacetRequest facetRequest, ServerIndexConfig indexConfig, String indexName) {
		for (ZuliaQuery.CountRequest countRequest : facetRequest.getCountRequestList()) {
			Facet facet = countRequest.getFacetField();
			validateFacet("Count facet", facet.getLabel(), facet.getPathList(), indexConfig, indexName);
		}

		for (ZuliaQuery.StatRequest statRequest : facetRequest.getStatRequestList()) {
			Facet facet = statRequest.getFacetField();
			// a stat request with no facet is a stat over all matching documents
			if (!facet.getLabel().isEmpty()) {
				validateFacet("Stat facet", facet.getLabel(), facet.getPathList(), indexConfig, indexName);
			}
		}

		for (ZuliaQuery.DrillDown drillDown : facetRequest.getDrillDownList()) {
			for (Facet facetValue : drillDown.getFacetValueList()) {
				validateFacet("Drill down", drillDown.getLabel(), facetValue.getPathList(), indexConfig, indexName);
			}
		}
	}

	private static void validateFacet(String requestType, String facetName, List<String> path, ServerIndexConfig indexConfig, String indexName) {
		if (!indexConfig.existingFacet(facetName)) {
			throw new IllegalArgumentException(
					requestType + " field <" + facetName + "> is not defined as a facetable field in index <" + indexName + ">");
		}
		// a flat facet holds a single level, so nothing exists below a path
		if (!path.isEmpty() && !indexConfig.isHierarchicalFacet(facetName)) {
			throw new IllegalArgumentException(
					requestType + " on <" + facetName + "> has the path <" + String.join("/", path) + "> but the facet is not hierarchical in index <"
							+ indexName + ">.  Expecting no path, or a facet configured as hierarchical");
		}
	}

}
