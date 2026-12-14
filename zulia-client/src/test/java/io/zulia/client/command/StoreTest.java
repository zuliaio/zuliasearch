package io.zulia.client.command;

import io.zulia.doc.ExternalBuilder;
import io.zulia.message.ZuliaBase.ExternalDocument;
import io.zulia.message.ZuliaServiceOuterClass.StoreRequest;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class StoreTest {

	private static ExternalBuilder external(String filename) {
		Document location = new Document("bucket", "shared").append("region", "us-east-1").append("key", "files/" + filename);
		return ExternalBuilder.newBuilder().setFilename(filename).setLocationData(location);
	}

	@Test
	public void externalDocumentsReachTheRequest() {
		Store store = new Store("doc1", "books").addExternalDocument(external("scan.pdf")).addExternalDocument(external("photo.png"));

		StoreRequest request = store.getRequest();

		Assertions.assertEquals(List.of("scan.pdf", "photo.png"), request.getExternalDocumentList().stream().map(ExternalDocument::getFilename).toList());
		for (ExternalDocument externalDocument : request.getExternalDocumentList()) {
			Assertions.assertEquals("doc1", externalDocument.getDocumentUniqueId());
			Assertions.assertEquals("books", externalDocument.getIndexName());
		}
	}

	@Test
	public void setExternalDocumentsReachTheRequest() {
		ExternalDocument externalDocument = external("scan.pdf").setDocumentUniqueId("doc1").setIndexName("books").build();

		StoreRequest request = new Store("doc1", "books").setExternalDocuments(List.of(externalDocument)).getRequest();

		Assertions.assertEquals(List.of(externalDocument), request.getExternalDocumentList());
	}

	@Test
	public void storeWithoutExternalDocumentsSendsNone() {
		Assertions.assertEquals(0, new Store("doc1", "books").getRequest().getExternalDocumentCount());
		Assertions.assertEquals(0, new Store("doc1", "books").setExternalDocuments(null).getRequest().getExternalDocumentCount());
	}
}
