package io.zulia.client.result;

import io.zulia.message.ZuliaQuery.ScoredResult;

import java.util.List;

/**
 * The hits whose record was missing or stored again after the search, up to where the handler stopped. The handler gets a changed hit with its new
 * document and its old score and sort values.
 */
public record FetchHitsResult(List<ScoredResult> missing, List<ScoredResult> changed, boolean stopped) {

}
