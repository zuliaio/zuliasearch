package io.zulia.util;

import com.google.protobuf.ByteString;
import com.j256.simplemagic.ContentInfo;
import com.j256.simplemagic.ContentInfoUtil;
import com.mongodb.MongoClientSettings;
import org.bson.BsonBinaryReader;
import org.bson.BsonBinaryWriter;
import org.bson.Document;
import org.bson.Float32BinaryVector;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.codecs.pojo.PojoCodecProvider;
import org.bson.io.BasicOutputBuffer;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.bson.codecs.configuration.CodecRegistries.fromProviders;
import static org.bson.codecs.configuration.CodecRegistries.fromRegistries;

public class ZuliaUtil {

	private static CodecRegistry pojoCodecRegistry = fromRegistries(MongoClientSettings.getDefaultCodecRegistry(),
			fromProviders(PojoCodecProvider.builder().automatic(true).build()));

	public static void handleListsUniqueValues(Object o, Consumer<? super Object> action) {
		Set<Object> objects = new LinkedHashSet<>();
		handleLists(o, objects::add, false);

		for (Object object : objects) {
			action.accept(object);
		}
	}

	public static void handleListsUniqueValues(Object o, Consumer<? super Object> action, AtomicInteger listSize, AtomicInteger setSize) {
		Set<Object> objects = new LinkedHashSet<>();
		handleLists(o, objects::add, listSize, false);

		for (Object object : objects) {
			setSize.incrementAndGet();
			action.accept(object);
		}
	}

	public static void handleListsRetainNullAndEmpty(Object o, Consumer<? super Object> action) {
		handleLists(o, action, new AtomicInteger(), true);
	}

	public static void handleLists(Object o, Consumer<? super Object> action) {
		handleLists(o, action, new AtomicInteger(), false);
	}

	public static void handleLists(Object o, Consumer<? super Object> action, AtomicInteger listSize) {
		handleLists(o, action, listSize, false);
	}

	public static void handleLists(Object o, Consumer<? super Object> action, boolean retainNullAndEmpty) {
		handleLists(o, action, new AtomicInteger(), retainNullAndEmpty);
	}

	public static void handleLists(Object o, Consumer<? super Object> action, AtomicInteger listSize, boolean retainNullAndEmpty) {
		if (o instanceof Collection<?> c) {
			for (Object obj : c) {
				handleLists(obj, action, listSize, retainNullAndEmpty);
			}

		}
		else if (o instanceof Object[] arr) {
			for (Object obj : arr) {
				handleLists(obj, action, listSize, retainNullAndEmpty);
			}
		}
		else {
			if (retainNullAndEmpty) {
				listSize.incrementAndGet();
				action.accept(o);
			}
			else if (o != null) {
				listSize.incrementAndGet();
				action.accept(o);
			}
		}
	}

	public static byte[] mongoDocumentToByteArray(Document mongoDocument) {
		BasicOutputBuffer outputBuffer = new BasicOutputBuffer();
		BsonBinaryWriter writer = new BsonBinaryWriter(outputBuffer);

		EncoderContext encoderContext = EncoderContext.builder().isEncodingCollectibleDocument(true).build();
		if (pojoCodecRegistry != null) {
			new DocumentCodec(pojoCodecRegistry).encode(writer, mongoDocument, encoderContext);
		}
		else {
			new DocumentCodec().encode(writer, mongoDocument, encoderContext);
		}
		return outputBuffer.toByteArray();
	}

	public static ByteString mongoDocumentToByteString(Document mongoDocument) {
		return ByteString.copyFrom(mongoDocumentToByteArray(mongoDocument));
	}

	public static Document byteStringToMongoDocument(ByteString bytes) {
		if (bytes != null) {
			return byteArrayToMongoDocument(bytes.toByteArray());
		}
		return new Document();
	}

	public static Document byteArrayToMongoDocument(byte[] byteArray) {
		if (byteArray != null && byteArray.length != 0) {
			BsonBinaryReader bsonReader = new BsonBinaryReader(ByteBuffer.wrap(byteArray));
			DecoderContext decoderContext = DecoderContext.builder().build();
			if (pojoCodecRegistry != null) {
				return new DocumentCodec(pojoCodecRegistry).decode(bsonReader, decoderContext);
			}
			else {
				return new DocumentCodec().decode(bsonReader, decoderContext);
			}
		}
		return new Document();
	}

	public static int computeLevenshteinDistance(String string1, String string2) {

		char[] str1 = string1.toCharArray();
		char[] str2 = string2.toCharArray();

		int insert = 40;
		int delete = 40;
		int substitute = 40;
		int substituteCase = 1;

		if (string1.length() < string2.length()) {
			insert = 2;
		}
		int[][] distance = new int[str1.length + 1][str2.length + 1];

		for (int i = 0; i <= str1.length; i++) {
			distance[i][0] = i * delete;
		}
		for (int j = 0; j <= str2.length; j++) {
			distance[0][j] = j * insert;
		}

		for (int i = 1; i <= str1.length; i++) {
			for (int j = 1; j <= str2.length; j++) {
				boolean same = (str1[i - 1] == str2[j - 1]);

				int subPen = 0;

				if (!same) {
					if (Character.toLowerCase(str1[i - 1]) == Character.toLowerCase(str2[j - 1])) {
						subPen = substituteCase;
					}
					else {
						subPen = substitute;
					}
				}

				distance[i][j] = minimum(distance[i - 1][j] + delete, distance[i][j - 1] + insert, distance[i - 1][j - 1] + subPen);
			}
		}
		return distance[str1.length][str2.length];
	}

	private static int minimum(int a, int b, int c) {
		if (a <= b && a <= c)
			return a;
		if (b <= a && b <= c)
			return b;
		return c;
	}

	public static void setPojoCodecRegistry(CodecRegistry pojoCodecRegistry) {
		ZuliaUtil.pojoCodecRegistry = pojoCodecRegistry;
	}

	public static CodecRegistry getPojoCodecRegistry() {
		return pojoCodecRegistry;
	}

	public static String guessExtension(File file) {
		ContentInfoUtil util = new ContentInfoUtil();
		try {
			ContentInfo info = util.findMatch(file);
			return info.getContentType().getMimeType();
		}
		catch (Exception e) {
			return "";
		}
	}

	public static String guessExtension(byte[] bytes) {
		ContentInfoUtil util = new ContentInfoUtil();
		try {
			ContentInfo info = util.findMatch(bytes);
			return info.getContentType().getMimeType();
		}
		catch (Exception e) {
			return "";
		}
	}

	public static Document jsonToMongoDocument(String json) {
		return Document.parse(json);
	}

	public static String mongoDocumentToJson(Document document) {
		return mongoDocumentToJson(document, false);
	}

	public static String mongoDocumentToJson(Document document, boolean pretty) {
		if (pretty) {
			return document.toJson(JsonWriterSettings.builder().indent(true).outputMode(JsonMode.RELAXED).build());
		}
		return document.toJson();
	}

	/**
	 * Converts a collection of numbers to a {@code float[]}, accepting any {@link Number} subtype.
	 */
	public static float[] toFloatArray(Collection<? extends Number> collection) {
		float[] result = new float[collection.size()];
		int i = 0;
		for (Number element : collection) {
			result[i++] = element.floatValue();
		}
		return result;
	}

	/**
	 * {@link #toFloatArray(Collection)} for an erased collection. Elements must be {@link Number} or iteration throws ClassCastException.
	 */
	@SuppressWarnings("unchecked")
	public static float[] toFloatArrayUnchecked(Collection<?> collection) {
		return toFloatArray((Collection<? extends Number>) collection);
	}

	/**
	 * Converts a collection of numbers to a {@code double[]}, accepting any {@link Number} subtype.
	 */
	public static double[] toDoubleArray(Collection<? extends Number> collection) {
		double[] result = new double[collection.size()];
		int i = 0;
		for (Number element : collection) {
			result[i++] = element.doubleValue();
		}
		return result;
	}

	/**
	 * {@link #toDoubleArray(Collection)} for an erased collection. Elements must be {@link Number} or iteration throws ClassCastException.
	 */
	@SuppressWarnings("unchecked")
	public static double[] toDoubleArrayUnchecked(Collection<?> collection) {
		return toDoubleArray((Collection<? extends Number>) collection);
	}

	/**
	 * Reads a vector stored as a list of numbers or as a BSON float32 binary vector.
	 */
	public static float[] getFloatArray(Document document, String fieldName, float[] defaultValue) {
		if (document.get(fieldName) instanceof Float32BinaryVector binary) {
			// getData returns the backing array, and the list form returns a fresh one
			return binary.getData().clone();
		}
		List<Number> vector = document.getList(fieldName, Number.class);
		if (vector == null) {
			return defaultValue;
		}
		return toFloatArray(vector);
	}

	/**
	 * Reads a vector stored as a list of numbers or as a BSON float32 binary vector.
	 */
	public static double[] getDoubleArray(Document document, String fieldName, double[] defaultValue) {
		if (document.get(fieldName) instanceof Float32BinaryVector binary) {
			float[] floats = binary.getData();
			double[] doubles = new double[floats.length];
			for (int i = 0; i < floats.length; i++) {
				doubles[i] = floats[i];
			}
			return doubles;
		}
		List<Number> vector = document.getList(fieldName, Number.class);
		if (vector == null) {
			return defaultValue;
		}
		return toDoubleArray(vector);
	}

	public static void filterDocument(org.bson.Document mongoDocument, Collection<String> returnFields) {
		filterDocument(mongoDocument, new FieldAndSubFields(returnFields), FieldAndSubFields.NO_FIELDS);
	}

	public static void filterDocument(org.bson.Document mongoDocument, FieldAndSubFields returnFields) {
		filterDocument(mongoDocument, returnFields, FieldAndSubFields.NO_FIELDS);
	}

	public static void filterDocument(org.bson.Document mongoDocument, Collection<String> returnFields, Collection<String> maskFields) {
		filterDocument(mongoDocument, new FieldAndSubFields(returnFields), new FieldAndSubFields(maskFields));
	}

	public static void filterDocument(org.bson.Document mongoDocument, FieldAndSubFields returnFields, FieldAndSubFields maskFields) {

		boolean hasReturn = !returnFields.getTopLevelFields().isEmpty();
		boolean hasMask = !maskFields.getTopLevelFields().isEmpty();

		if (!hasReturn && hasMask) {
			Map<String, Set<String>> topLevelToChildren = maskFields.getTopLevelToChildren();
			for (String topLevelField : maskFields.getTopLevelFields()) {
				if (!topLevelToChildren.containsKey(topLevelField)) {
					mongoDocument.remove(topLevelField);
				}
				else {
					Object subDoc = mongoDocument.get(topLevelField);
					ZuliaUtil.handleLists(subDoc, subDocItem -> {
						if (subDocItem instanceof org.bson.Document) {

							Collection<String> subFieldsToMask =
									topLevelToChildren.get(topLevelField) != null ? topLevelToChildren.get(topLevelField) : Collections.emptyList();

							filterDocument((org.bson.Document) subDocItem, FieldAndSubFields.NO_FIELDS, new FieldAndSubFields(subFieldsToMask));
						}
						else if (subDocItem == null) {

						}
						else {
							//TODO: warn user?
						}
					});
				}
			}
		}
		else if (hasReturn) {
			Set<String> topLevelFieldsToReturn = returnFields.getTopLevelFields();
			Set<String> topLevelFieldsToMask = maskFields.getTopLevelFields();
			Map<String, Set<String>> topLevelToChildrenToMask = maskFields.getTopLevelToChildren();
			Map<String, Set<String>> topLevelToChildrenToReturn = returnFields.getTopLevelToChildren();

			ArrayList<String> allDocumentKeys = new ArrayList<>(mongoDocument.keySet());
			for (String topLevelField : allDocumentKeys) {

				if ((!topLevelFieldsToReturn.contains(topLevelField) && !topLevelToChildrenToMask.containsKey(topLevelField))
						|| topLevelFieldsToMask.contains(topLevelField) && !topLevelToChildrenToMask.containsKey(topLevelField)) {
					mongoDocument.remove(topLevelField);
				}

				if (topLevelToChildrenToReturn.containsKey(topLevelField) || topLevelToChildrenToMask.containsKey(topLevelField)) {
					Object subDoc = mongoDocument.get(topLevelField);
					ZuliaUtil.handleLists(subDoc, subDocItem -> {
						if (subDocItem instanceof org.bson.Document) {

							Collection<String> subFieldsToReturn = topLevelToChildrenToReturn.get(topLevelField) != null ?
									topLevelToChildrenToReturn.get(topLevelField) :
									Collections.emptyList();

							Collection<String> subFieldsToMask =
									topLevelToChildrenToMask.get(topLevelField) != null ? topLevelToChildrenToMask.get(topLevelField) : Collections.emptyList();

							filterDocument((org.bson.Document) subDocItem, new FieldAndSubFields(subFieldsToReturn), new FieldAndSubFields(subFieldsToMask));
						}
						else if (subDocItem == null) {

						}
						else {
							//TODO: warn user?
						}
					});

				}
			}
		}

	}
}
