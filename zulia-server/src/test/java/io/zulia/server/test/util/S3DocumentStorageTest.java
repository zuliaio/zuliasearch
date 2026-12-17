package io.zulia.server.test.util;

import io.zulia.doc.ExternalBuilder;
import io.zulia.message.ZuliaBase.ExternalDocument;
import io.zulia.message.ZuliaQuery.FetchType;
import io.zulia.server.config.cluster.S3Config;
import io.zulia.server.filestorage.S3DocumentStorage;
import io.zulia.server.util.MongoProvider;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;

import java.util.ArrayList;
import java.util.List;

public class S3DocumentStorageTest {

	private static final String DB_NAME = "s3DocumentStorageTestFs";
	private static final String INDEX = "s3Index";
	private static final String REGION = "us-east-1";

	private final RecordingS3 s3 = new RecordingS3();

	@AfterEach
	public void cleanup() {
		MongoProvider.getMongoClient().getDatabase(DB_NAME).drop();
	}

	@Test
	public void missingFileIsNullForEveryFetchType() throws Exception {
		S3DocumentStorage storage = storage();
		storage.registerExternalDocument(external("id1", "scan.pdf"));

		for (FetchType fetchType : List.of(FetchType.NONE, FetchType.META, FetchType.FULL, FetchType.ALL)) {
			Assertions.assertNull(storage.getAssociatedDocument("id1", "missing.pdf", fetchType), "a missing file fetched as " + fetchType);
			Assertions.assertNull(storage.getAssociatedDocument("id2", "scan.pdf", fetchType), "a file of a missing document fetched as " + fetchType);
		}
		Assertions.assertEquals("scan.pdf", storage.getAssociatedDocument("id1", "scan.pdf", FetchType.META).getFilename());
	}

	@Test
	public void deleteOfARegistrationLeavesItsExternalObjectAlone() {
		S3DocumentStorage storage = storage();
		storage.registerExternalDocument(external("id1", "scan.pdf"));
		storage.registerExternalDocument(external("id1", "photo.png"));
		storage.registerExternalDocument(external("id1", "form.pdf"));

		storage.deleteAssociatedDocument("id1", "scan.pdf");
		Assertions.assertEquals(List.of("photo.png", "form.pdf"), storage.getAssociatedFilenames("id1"));

		storage.deleteAssociatedDocuments("id1");
		Assertions.assertTrue(storage.getAssociatedFilenames("id1").isEmpty());

		Assertions.assertTrue(s3.deletedKeys.isEmpty(), "deleting a registration must not delete the object it points at, deleted " + s3.deletedKeys);
	}

	private S3DocumentStorage storage() {
		S3Config s3Config = new S3Config();
		s3Config.setS3BucketName("zulia-documents");
		s3Config.setRegion(REGION);
		return new S3DocumentStorage(MongoProvider.getMongoClient(), INDEX, DB_NAME, false, s3Config, s3);
	}

	private static ExternalDocument external(String uniqueId, String filename) {
		Document location = new Document("bucket", "someone-elses-documents").append("region", REGION).append("key", "archive/" + filename);
		return ExternalBuilder.newBuilder().setIndexName(INDEX).setDocumentUniqueId(uniqueId).setFilename(filename).setLocationData(location).build();
	}

	/** Stands in for S3 and keeps the keys it was asked to delete */
	private static final class RecordingS3 implements S3Client {

		private final List<String> deletedKeys = new ArrayList<>();

		@Override
		public DeleteObjectResponse deleteObject(DeleteObjectRequest request) {
			deletedKeys.add(request.bucket() + "/" + request.key());
			return DeleteObjectResponse.builder().build();
		}

		@Override
		public String serviceName() {
			return SERVICE_NAME;
		}

		@Override
		public void close() {
		}
	}
}
