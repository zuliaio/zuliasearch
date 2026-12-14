package io.zulia.ui.rest;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import io.micronaut.context.ApplicationContext;
import io.zulia.ui.rest.persistence.MongoRefreshTokenConfiguration;
import io.zulia.ui.rest.persistence.RefreshTokenRepository;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.zulia.ui.rest.TestConstants.USERNAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Refresh tokens are removed by a TTL index. The repository wrote them to the database named in the connection
 * string, and the index was created in the configured one, so no token ever expired.
 */
public class RefreshTokenExpiryTest {

	@Test
	void tokensAreStoredInTheCollectionThatExpiresThem() {
		assertStoredWhereTheyExpire(System.getProperty("mongodb.uri"));
	}

	@Test
	void connectionStringWithoutADatabaseStoresThemThereToo() {
		// the form of the default: no database, options after the question mark
		String server = System.getProperty("mongodb.uri").replaceFirst("/test$", "");
		assertStoredWhereTheyExpire(server + "/?retryWrites=false&retryReads=false");
	}

	private static void assertStoredWhereTheyExpire(String mongoUri) {
		try (ApplicationContext context = ApplicationContext.run(Map.of("mongodb.uri", mongoUri))) {
			assertEquals(mongoUri, context.getRequiredProperty("mongodb.uri", String.class));

			RefreshTokenRepository repository = context.getBean(RefreshTokenRepository.class);
			MongoRefreshTokenConfiguration configuration = context.getBean(MongoRefreshTokenConfiguration.class);
			MongoCollection<Document> expiring = context.getBean(MongoClient.class).getDatabase(configuration.getName())
					.getCollection(configuration.getCollection());

			String refreshToken = UUID.randomUUID().toString();
			repository.save(USERNAME, refreshToken, false);
			try {
				assertEquals(1, expiring.countDocuments(Filters.eq("refreshToken", refreshToken)),
						"the token should be stored in " + expiring.getNamespace() + ", the collection with the TTL index");
				assertTrue(repository.findByRefreshToken(refreshToken).isPresent());

				boolean expiresAfterADay = false;
				for (Document index : expiring.listIndexes()) {
					Document key = index.get("key", Document.class);
					Number seconds = index.get("expireAfterSeconds", Number.class);
					if (key.containsKey("dateCreated") && seconds != null && seconds.longValue() == TimeUnit.HOURS.toSeconds(24)) {
						expiresAfterADay = true;
					}
				}
				assertTrue(expiresAfterADay, expiring.getNamespace() + " should have a 24 hour TTL index on dateCreated");
			}
			finally {
				expiring.deleteMany(Filters.eq("refreshToken", refreshToken));
			}
		}
	}
}
