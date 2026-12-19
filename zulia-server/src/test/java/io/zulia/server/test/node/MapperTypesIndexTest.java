package io.zulia.server.test.node;

import io.zulia.client.command.FetchDocument;
import io.zulia.client.command.builder.FilterQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.command.builder.Sort;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.rest.ZuliaRESTClient;
import io.zulia.client.rest.options.SearchREST;
import io.zulia.fields.Mapper;
import io.zulia.fields.annotations.Indexed;
import io.zulia.fields.annotations.Settings;
import io.zulia.fields.annotations.Sorted;
import io.zulia.fields.annotations.UniqueId;
import io.zulia.rest.dto.SearchResultsDTO;
import io.zulia.server.test.node.shared.RestNodeExtension;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * Stores objects with Instant, LocalDate and BigDecimal fields through a Mapper and checks that the server indexes and
 * sorts them as dates and numbers, and that the stored values read back unchanged over gRPC and REST.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class MapperTypesIndexTest {

	@RegisterExtension
	static final RestNodeExtension nodeExtension = new RestNodeExtension(1);

	private static final String INDEX_NAME = "mapperTypesIndexTest";

	@Settings(indexName = INDEX_NAME, numberOfShards = 1)
	private static class Payment {

		@UniqueId
		private String id;

		@Indexed
		@Sorted
		private Instant received;

		@Indexed
		@Sorted
		private LocalDate due;

		@Indexed
		@Sorted
		private BigDecimal amount;

		private Payment(String id, Instant received, LocalDate due, BigDecimal amount) {
			this.id = id;
			this.received = received;
			this.due = due;
			this.amount = amount;
		}
	}

	private static final Mapper<Payment> MAPPER = new Mapper<>(Payment.class);

	// the last amount differs from a double by less than a double can hold, and the first date is before 1970
	private static final List<Payment> PAYMENTS = List.of(new Payment("1", Instant.parse("1957-10-04T19:28:34Z"), LocalDate.of(1957, 11, 3), new BigDecimal("9.99")),
			new Payment("2", Instant.parse("2024-02-29T13:45:30.120Z"), LocalDate.of(2024, 3, 31), new BigDecimal("250.00")),
			new Payment("3", Instant.parse("2025-06-01T00:00:00Z"), LocalDate.of(2025, 6, 30), new BigDecimal("1234567890.12345678901234567")));

	@Test
	@Order(1)
	public void createIndexAndStore() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getGrpcClient();
		zuliaWorkPool.createIndex(MAPPER.createOrUpdateIndex());
		for (Payment payment : PAYMENTS) {
			zuliaWorkPool.store(MAPPER.createStore(payment));
		}
	}

	@Test
	@Order(2)
	public void rangeQueries() throws Exception {
		Assertions.assertEquals(List.of("2"), ids(new Search(INDEX_NAME).addQuery(new FilterQuery("received:[2024-01-01 TO 2024-12-31]"))));
		Assertions.assertEquals(List.of("1"), ids(new Search(INDEX_NAME).addQuery(new FilterQuery("received:[1950-01-01 TO 1960-01-01]"))));
		Assertions.assertEquals(List.of("2"), ids(new Search(INDEX_NAME).addQuery(new FilterQuery("due:2024-03-31"))));
		Assertions.assertEquals(List.of("3"), ids(new Search(INDEX_NAME).addQuery(new FilterQuery("due:[2025-01-01 TO *]"))));
		Assertions.assertEquals(List.of("2"), ids(new Search(INDEX_NAME).addQuery(new FilterQuery("amount:[100 TO 1000]"))));
		Assertions.assertEquals(List.of("1"), ids(new Search(INDEX_NAME).addQuery(new FilterQuery("amount:9.99"))));
	}

	@Test
	@Order(3)
	public void sorts() throws Exception {
		Assertions.assertEquals(List.of("3", "2", "1"), ids(new Search(INDEX_NAME).addSort(new Sort("received").descending())));
		Assertions.assertEquals(List.of("1", "2", "3"), ids(new Search(INDEX_NAME).addSort(new Sort("due").ascending())));
		Assertions.assertEquals(List.of("3", "2", "1"), ids(new Search(INDEX_NAME).addSort(new Sort("amount").descending())));
	}

	@Test
	@Order(4)
	public void mappedReadsReturnTheStoredValues() throws Exception {
		ZuliaWorkPool zuliaWorkPool = nodeExtension.getGrpcClient();

		List<Payment> searched = zuliaWorkPool.search(new Search(INDEX_NAME).setAmount(10).setRealtime(true).addSort(new Sort("amount").ascending()))
				.getMappedDocuments(MAPPER);
		Assertions.assertEquals(PAYMENTS.size(), searched.size());
		for (int i = 0; i < PAYMENTS.size(); i++) {
			assertSame(PAYMENTS.get(i), searched.get(i));
		}

		for (Payment payment : PAYMENTS) {
			assertSame(payment, zuliaWorkPool.fetch(new FetchDocument(payment.id, INDEX_NAME)).getDocument(MAPPER));
		}
	}

	@Test
	@Order(5)
	public void restReturnsTheStoredValues() throws Exception {
		ZuliaRESTClient restClient = nodeExtension.getRESTClient();
		Payment exact = PAYMENTS.get(2);

		Document fetched = restClient.fetchRecord(INDEX_NAME, exact.id, true);
		Assertions.assertEquals(new Decimal128(exact.amount), fetched.get("amount"));
		assertSame(exact, MAPPER.fromDocument(fetched));

		SearchResultsDTO results = restClient.search(new SearchREST(INDEX_NAME).setQuery("amount:[1000 TO *]").setRows(10));
		Assertions.assertEquals(1, results.getTotalHits());
		// a search response is plain JSON, so the decimal arrives as a JSON number
		Document searched = results.getResults().getFirst().getDocument();
		Assertions.assertInstanceOf(Number.class, searched.get("amount"), "REST search did not return the decimal as a number: " + searched);
		Assertions.assertEquals(exact.amount.doubleValue(), ((Number) searched.get("amount")).doubleValue());
		Assertions.assertNotNull(searched.get("received"), "REST search dropped the date: " + searched);
	}

	private static List<String> ids(Search search) throws Exception {
		return nodeExtension.getGrpcClient().search(search.setAmount(10).setRealtime(true)).getDocuments().stream().map(document -> document.getString("id")).toList();
	}

	private static void assertSame(Payment expected, Payment actual) {
		Assertions.assertEquals(expected.id, actual.id);
		Assertions.assertEquals(expected.received, actual.received);
		Assertions.assertEquals(expected.due, actual.due);
		Assertions.assertEquals(expected.amount, actual.amount);
	}

}
