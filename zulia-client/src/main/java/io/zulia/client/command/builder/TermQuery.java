package io.zulia.client.command.builder;

import io.zulia.message.ZuliaQuery;

import java.util.Arrays;
import java.util.Collection;

public class TermQuery implements QueryBuilder {

	private final ZuliaQuery.Query.Builder builder;

	public TermQuery(String... field) {
		this(Arrays.asList(field));
	}

	public TermQuery(Collection<String> field) {
		if (field.isEmpty()) {
			throw new IllegalArgumentException("Field(s) must be not empty");
		}

		builder = ZuliaQuery.Query.newBuilder().addAllQf(field).setQueryType(ZuliaQuery.Query.QueryType.TERMS);
	}

	public TermQuery addTerm(String term) {
		builder.addTerm(term);
		return this;
	}

	public TermQuery addTerms(Iterable<String> term) {
		builder.addAllTerm(term);
		return this;
	}

	public TermQuery addTerms(String... terms) {
		for (String term : terms) {
			builder.addTerm(term);
		}
		return this;
	}

	public TermQuery exclude() {
		builder.setQueryType(ZuliaQuery.Query.QueryType.TERMS_NOT);
		return this;
	}

	public TermQuery include() {
		builder.setQueryType(ZuliaQuery.Query.QueryType.TERMS);
		return this;
	}

	/**
	 * Matches each term byte for byte against the indexed terms. This is the default.
	 */
	public TermQuery verbatim() {
		builder.setTermHandling(ZuliaQuery.Query.TermHandling.VERBATIM);
		return this;
	}

	/**
	 * Runs each term through the single term filters of the field's analyzer (lowercase, folding, stemming) before matching.
	 * A term is never split into tokens.
	 */
	public TermQuery normalized() {
		builder.setTermHandling(ZuliaQuery.Query.TermHandling.NORMALIZED);
		return this;
	}

	public TermQuery clearTerms() {
		builder.clearTerm();
		return this;
	}

	@Override
	public ZuliaQuery.Query getQuery() {
		return builder.build();
	}

}
