package io.zulia.server.test.util;

import io.zulia.util.ZuliaUtil;
import org.bson.BinaryVector;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * A stored vector reads the same whether the document holds a list of numbers or a BSON float32 binary vector.
 */
public class StoredVectorReadTest {

	private static final float[] FLOATS = { 0.25f, -0.5f, 0.75f };

	@Test
	public void bothFormsReadAsFloats() {
		Assertions.assertArrayEquals(FLOATS, ZuliaUtil.getFloatArray(new Document("v", List.of(0.25d, -0.5d, 0.75d)), "v", null));
		Assertions.assertArrayEquals(FLOATS, ZuliaUtil.getFloatArray(new Document("v", BinaryVector.floatVector(FLOATS)), "v", null));
	}

	@Test
	public void bothFormsReadAsDoubles() {
		double[] doubles = { 0.25d, -0.5d, 0.75d };
		Assertions.assertArrayEquals(doubles, ZuliaUtil.getDoubleArray(new Document("v", List.of(0.25f, -0.5f, 0.75f)), "v", null));
		Assertions.assertArrayEquals(doubles, ZuliaUtil.getDoubleArray(new Document("v", BinaryVector.floatVector(FLOATS)), "v", null));
	}

	@Test
	public void aMissingVectorReadsAsTheDefault() {
		float[] fallback = { 1f };
		Assertions.assertSame(fallback, ZuliaUtil.getFloatArray(new Document(), "v", fallback));
		Assertions.assertNull(ZuliaUtil.getDoubleArray(new Document(), "v", null));
	}

	@Test
	public void theReturnedArrayIsNotTheStoredOne() {
		Document document = new Document("v", BinaryVector.floatVector(FLOATS.clone()));
		ZuliaUtil.getFloatArray(document, "v", null)[0] = 9f;
		Assertions.assertArrayEquals(FLOATS, ZuliaUtil.getFloatArray(document, "v", null));
	}
}
