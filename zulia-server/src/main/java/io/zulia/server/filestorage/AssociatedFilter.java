package io.zulia.server.filestorage;

import org.bson.BsonRegularExpression;
import org.bson.Document;

/** The filter a caller sends to list associated documents, limited to field names with an exact value. */
public final class AssociatedFilter {

	private AssociatedFilter() {
	}

	/** Returns a MongoDB filter that compares each value as it is, so nothing in the caller's filter can run as an operator. */
	public static Document exactValues(Document filter) {
		Document exact = new Document();
		filter.forEach((field, value) -> {
			if (field.startsWith("$") || isOperator(value)) {
				throw new IllegalArgumentException(
						"Associated document filter on <" + field + "> with <" + value + "> is not allowed, each field must have an exact value to match");
			}
			exact.append(field, new Document("$eq", value));
		});
		return exact;
	}

	// $eq already makes these harmless, they are refused so the caller gets a reason and not an empty list
	private static boolean isOperator(Object value) {
		return value instanceof BsonRegularExpression || value instanceof Document document && document.keySet().stream().anyMatch(key -> key.startsWith("$"));
	}
}
