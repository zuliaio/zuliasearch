package io.zulia.check;

import io.zulia.client.command.builder.FilterQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ZuliaPoolConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.rest.ZuliaRESTClient;
import io.zulia.fields.Mapper;
import io.zulia.fields.annotations.Indexed;
import io.zulia.fields.annotations.UniqueId;
import io.zulia.message.ZuliaQuery;
import org.bson.Document;

/**
 * Touches the parts of the client that load its dependencies. It needs no running server.
 */
public class MavenClientCheck {

	private static class Book {

		@UniqueId
		private final String id;

		@Indexed
		private final String title;

		private Book(String id, String title) {
			this.id = id;
			this.title = title;
		}
	}

	public static void main(String[] args) throws Exception {
		// generated message classes fail to load when Maven resolves an older protobuf-java than they were built with
		ZuliaQuery.Query query = ZuliaQuery.Query.newBuilder().setQ("title:search").build();
		require(ZuliaQuery.Query.parseFrom(query.toByteArray()).getQ().equals("title:search"), "a message did not survive a round trip");

		Search search = new Search("books").addQuery(new FilterQuery("title:search")).setAmount(10);
		require(search.getRequest().getAmount() == 10, "a search was not built");

		Mapper<Book> mapper = new Mapper<>(Book.class);
		Document document = mapper.toDocument(new Book("1", "Search"));
		require(mapper.fromDocument(document).title.equals("Search"), "an object did not survive a round trip through the mapper");

		// both clients load their network libraries when built and connect only on first use
		try (ZuliaWorkPool pool = new ZuliaWorkPool(new ZuliaPoolConfig().addNode("localhost").setNodeUpdateEnabled(false));
				ZuliaRESTClient rest = new ZuliaRESTClient("localhost", 32192)) {
			System.out.println("Built " + pool.getClass().getSimpleName() + " and " + rest.getClass().getSimpleName());
		}

		System.out.println("The published Zulia client works from Maven");
	}

	private static void require(boolean condition, String message) {
		if (!condition) {
			throw new IllegalStateException("Maven client check failed, " + message);
		}
	}

}
