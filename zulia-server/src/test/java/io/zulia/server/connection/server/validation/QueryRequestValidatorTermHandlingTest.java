package io.zulia.server.connection.server.validation;

import io.zulia.message.ZuliaQuery.Query;
import io.zulia.message.ZuliaServiceOuterClass.QueryRequest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class QueryRequestValidatorTermHandlingTest {

	@Test
	public void knownTermHandlingIsKept() {
		Query normalized = Query.newBuilder().setQueryType(Query.QueryType.TERMS).addQf("code").addTerm("ABC").setTermHandling(Query.TermHandling.NORMALIZED)
				.build();
		QueryRequest request = QueryRequest.newBuilder().addIndex("articles").addQuery(normalized).build();
		Assertions.assertEquals(Query.TermHandling.NORMALIZED, new QueryRequestValidator().validateAndSetDefault(request).getQuery(0).getTermHandling());
	}

	@Test
	public void unknownTermHandlingIsRejectedWithTheValueNamed() {
		// a newer client can send a value this server has no name for
		Query fromNewerClient = Query.newBuilder().setQueryType(Query.QueryType.TERMS).addQf("code").addTerm("ABC").setTermHandlingValue(5).build();
		QueryRequest request = QueryRequest.newBuilder().addIndex("articles").addQuery(fromNewerClient).build();

		IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> new QueryRequestValidator().validateAndSetDefault(request));
		Assertions.assertEquals("Term handling value 5 on the query for fields [code] is not one this server knows.  Expected 0 (VERBATIM) or 1 (NORMALIZED).",
				e.getMessage());
	}
}
