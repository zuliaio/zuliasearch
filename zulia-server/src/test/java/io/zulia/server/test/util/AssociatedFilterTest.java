package io.zulia.server.test.util;

import io.zulia.server.filestorage.AssociatedFilter;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class AssociatedFilterTest {

	@Test
	public void everyValueIsComparedAsItIs() {
		Assertions.assertEquals(Document.parse("{filename: {$eq: 'a.txt'}, 'metadata.year': {$eq: 2024}, 'metadata.note': {$eq: null}}"),
				AssociatedFilter.exactValues(Document.parse("{filename: 'a.txt', 'metadata.year': 2024, 'metadata.note': null}")));
		Assertions.assertEquals(new Document(), AssociatedFilter.exactValues(new Document()), "no filter lists everything");
	}

	@Test
	public void operatorsDeeperInAValueStayUnderTheComparison() {
		Document value = Document.parse("{inner: {$gt: 1}}");
		Assertions.assertEquals(new Document("metadata", new Document("$eq", value)), AssociatedFilter.exactValues(new Document("metadata", value)));
	}

	@Test
	public void operatorsAndRegularExpressionsAreRefused() {
		for (String filter : List.of("{$where: 'true'}", "{$expr: {}}", "{filename: {$gt: ''}}", "{filename: {$in: ['a']}}",
				"{filename: {$regex: 'a', $options: ''}}", "{filename: /a/}")) {
			Document parsed = Document.parse(filter);
			IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () -> AssociatedFilter.exactValues(parsed), filter);
			Assertions.assertTrue(e.getMessage().contains("<" + parsed.keySet().iterator().next() + ">"), e.getMessage());
		}
	}
}
