package io.zulia.server.search.score;

import io.zulia.message.ZuliaQuery.ScoredResult;

import java.util.Comparator;

public class ReverseScoreCompare implements Comparator<ScoredResult> {

	@Override
	public int compare(ScoredResult o1, ScoredResult o2) {
		// ties are broken by ZuliaPostSortingComparator after every sort field
		return Double.compare(o1.getScore(), o2.getScore());
	}

}


