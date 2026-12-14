package io.zulia.tools.cmd.common;

import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * A dump writes a numeric id field as a bare number. Restore and import read the id with a text cast, so every record
 * of such a dump was rejected and the index came back empty.
 */
public class RecordIdTest {

	@Test
	public void textIdIsUsedAsItIs() {
		Assertions.assertEquals("abc", ZuliaCmdUtil.recordId(Document.parse("{\"id\": \"abc\"}"), null));
		Assertions.assertEquals("abc", ZuliaCmdUtil.recordId(Document.parse("{\"id\": \"abc\"}"), "id"));
	}

	@Test
	public void numericIdIsUsedAsItsText() {
		Assertions.assertEquals("12345", ZuliaCmdUtil.recordId(Document.parse("{\"id\": 12345}"), null));
		Assertions.assertEquals("9007199254740993", ZuliaCmdUtil.recordId(Document.parse("{\"id\": 9007199254740993}"), null));
		Assertions.assertEquals("42", ZuliaCmdUtil.recordId(Document.parse("{\"pmid\": 42, \"id\": \"other\"}"), "pmid"));
	}

	@Test
	public void objectIdIsUsedAsItsHexText() {
		String hex = "507f1f77bcf86cd799439011";
		Assertions.assertEquals(hex, ZuliaCmdUtil.recordId(Document.parse("{\"id\": {\"$oid\": \"" + hex + "\"}}"), null));
	}

	@Test
	public void missingIdFieldFallsBackToId() {
		Assertions.assertEquals("7", ZuliaCmdUtil.recordId(Document.parse("{\"id\": 7}"), "pmid"));
		Assertions.assertEquals("7", ZuliaCmdUtil.recordId(Document.parse("{\"pmid\": null, \"id\": 7}"), "pmid"));
	}

	@Test
	public void recordWithoutAnIdIsRefused() {
		IllegalArgumentException refused = Assertions.assertThrows(IllegalArgumentException.class,
				() -> ZuliaCmdUtil.recordId(Document.parse("{\"title\": \"no id\"}"), "pmid"));
		Assertions.assertTrue(refused.getMessage().contains("No id for record") && refused.getMessage().contains("no id"), refused.getMessage());
	}

	@Test
	public void idThatIsNotTextOrANumberIsRefusedWithItsFieldAndType() {
		IllegalArgumentException refused = Assertions.assertThrows(IllegalArgumentException.class,
				() -> ZuliaCmdUtil.recordId(Document.parse("{\"pmid\": {\"a\": 1}}"), "pmid"));
		Assertions.assertTrue(refused.getMessage().contains("<pmid>") && refused.getMessage().contains("<Document>"), refused.getMessage());
	}
}
