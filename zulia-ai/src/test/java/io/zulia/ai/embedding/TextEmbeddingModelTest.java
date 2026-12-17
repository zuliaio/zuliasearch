package io.zulia.ai.embedding;

import ai.djl.engine.Engine;
import io.zulia.util.VectorUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class TextEmbeddingModelTest {

	@ParameterizedTest
	@EnumSource(KnownEmbeddingModel.class)
	void testEmbed(KnownEmbeddingModel knownModel) throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(knownModel)) {
			float[] embedding = model.embed("lung cancer immunotherapy");
			assertNotNull(embedding);
			assertEquals(knownModel.getConfig().outputDimensions(), embedding.length);
		}
	}

	@ParameterizedTest
	@EnumSource(KnownEmbeddingModel.class)
	void testEmbedQueryAndPassage(KnownEmbeddingModel knownModel) throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(knownModel)) {
			float[] queryEmbedding = model.embedQuery("lung cancer immunotherapy");
			assertNotNull(queryEmbedding);
			assertEquals(model.getDimensions(), queryEmbedding.length);

			float[] passageEmbedding = model.embedPassage("This phase III trial evaluates pembrolizumab in NSCLC patients.");
			assertNotNull(passageEmbedding);
			assertEquals(model.getDimensions(), passageEmbedding.length);
		}
	}

	@ParameterizedTest
	@EnumSource(KnownEmbeddingModel.class)
	void testBatchEmbed(KnownEmbeddingModel knownModel) throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(knownModel)) {
			List<String> texts = List.of("lung cancer", "breast cancer", "heart disease");
			List<float[]> embeddings = model.batchEmbed(texts);
			assertEquals(3, embeddings.size());
			for (float[] embedding : embeddings) {
				assertEquals(model.getDimensions(), embedding.length);
			}
		}
	}

	@ParameterizedTest
	@EnumSource(value = KnownEmbeddingModel.class, names = { "ALL_MINILM_L6_V2", "NOMIC_EMBED_TEXT_V1_5_256" })
	void batchEmbedMatchesSingleEmbedInCallerOrder(KnownEmbeddingModel knownModel) throws Exception {
		List<String> texts = mixedLengthTexts();
		// the config default, plus explicit limits that force many small sub-batches by count and budget, or by length ratio
		SubBatchLimits tight = new SubBatchLimits(3, 2000);
		SubBatchLimits narrow = new SubBatchLimits(64, 1_000_000, 1.1);

		try (TextEmbeddingModel model = TextEmbeddingModel.load(knownModel)) {
			List<float[]> singles = new ArrayList<>();
			for (String text : texts) {
				singles.add(model.embed(text));
			}
			assertMatchesSingles(knownModel, singles, model.batchEmbed(texts));
			assertMatchesSingles(knownModel, singles, model.batchEmbed(texts, tight));
			assertMatchesSingles(knownModel, singles, model.batchEmbed(texts, narrow));
			assertMatchesSingles(knownModel, singles, model.batchEmbed(texts, SubBatchLimits.GPU));
			assertTrue(model.batchEmbed(List.of()).isEmpty());

			List<float[]> singleQueries = new ArrayList<>();
			List<float[]> singlePassages = new ArrayList<>();
			for (String text : texts) {
				singleQueries.add(model.embedQuery(text));
				singlePassages.add(model.embedPassage(text));
			}
			assertMatchesSingles(knownModel, singleQueries, model.batchEmbedQuery(texts, tight));
			assertMatchesSingles(knownModel, singlePassages, model.batchEmbedPassage(texts, tight));
		}
	}

	/**
	 * Shuffled lengths so the length sort reorders them, and enough texts to span several sub-batches.
	 */
	private static List<String> mixedLengthTexts() {
		List<Integer> repeats = new ArrayList<>();
		for (int i = 0; i < 70; i++) {
			repeats.add(1 + (i * 37) % 60);
		}
		Collections.shuffle(repeats, new Random(7));
		List<String> texts = new ArrayList<>();
		for (int i = 0; i < repeats.size(); i++) {
			texts.add("document " + i + " " + "lung cancer immunotherapy trial ".repeat(repeats.get(i)));
		}
		return texts;
	}

	private static void assertMatchesSingles(KnownEmbeddingModel knownModel, List<float[]> singles, List<float[]> batch) {
		assertEquals(singles.size(), batch.size());
		for (int i = 0; i < singles.size(); i++) {
			assertArrayEquals(singles.get(i), batch.get(i), 1e-4f, "%s: batch vector %d differs from its single embed".formatted(knownModel, i));
		}
	}

	@Test
	void invalidSubBatchLimitsAreRejected() {
		IllegalArgumentException noInputs = assertThrows(IllegalArgumentException.class, () -> new SubBatchLimits(0, 4096));
		assertTrue(noInputs.getMessage().contains("maxInputs") && noInputs.getMessage().contains("0"), noInputs.getMessage());
		IllegalArgumentException noChars = assertThrows(IllegalArgumentException.class, () -> new SubBatchLimits(64, -1));
		assertTrue(noChars.getMessage().contains("maxPaddedChars") && noChars.getMessage().contains("-1"), noChars.getMessage());
		IllegalArgumentException lowRatio = assertThrows(IllegalArgumentException.class, () -> new SubBatchLimits(64, 4096, 0.5));
		assertTrue(lowRatio.getMessage().contains("maxLengthRatio") && lowRatio.getMessage().contains("0.5"), lowRatio.getMessage());
		assertThrows(IllegalArgumentException.class, () -> new SubBatchLimits(64, 4096, Double.NaN));
		assertEquals(Double.POSITIVE_INFINITY, new SubBatchLimits(64, 4096).maxLengthRatio());
		assertThrows(NullPointerException.class, () -> EmbeddingModelConfig.builder("https://huggingface.co/example/model", 768).subBatchLimits(null));
	}

	@Test
	void subBatchLimitsDefaultFromConfigThenDevice() throws Exception {
		String url = KnownEmbeddingModel.ALL_MINILM_L6_V2.getConfig().modelUrl();
		assertNull(EmbeddingModelConfig.builder(url, 384).build().subBatchLimits());
		try (TextEmbeddingModel model = TextEmbeddingModel.load(EmbeddingModelConfig.builder(url, 384).build())) {
			// the tests run on the CPU build of ONNX Runtime
			assertEquals(SubBatchLimits.CPU, model.getDefaultSubBatchLimits());
		}

		SubBatchLimits custom = new SubBatchLimits(8, 1000);
		try (TextEmbeddingModel model = TextEmbeddingModel.load(EmbeddingModelConfig.builder(url, 384).subBatchLimits(custom).build())) {
			assertEquals(custom, model.getDefaultSubBatchLimits());
		}
	}

	@ParameterizedTest
	@EnumSource(KnownEmbeddingModel.class)
	void testSimilarity(KnownEmbeddingModel knownModel) throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(knownModel)) {
			float[] cancerQuery = model.embedQuery("lung cancer treatment");
			float[] cancerDoc = model.embedPassage("A study on non-small cell lung cancer therapy options.");
			float[] unrelatedDoc = model.embedPassage("The history of Renaissance painting in Florence.");

			float similarScore = VectorUtil.cosineSimilarity(cancerQuery, cancerDoc);
			float dissimilarScore = VectorUtil.cosineSimilarity(cancerQuery, unrelatedDoc);

			assertTrue(similarScore > dissimilarScore,
					"%s: related text should have higher similarity (%f) than unrelated text (%f)".formatted(knownModel, similarScore, dissimilarScore));
		}
	}

	@ParameterizedTest
	@EnumSource(KnownEmbeddingModel.class)
	void testDimensions(KnownEmbeddingModel knownModel) throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(knownModel)) {
			assertEquals(knownModel.getConfig().outputDimensions(), model.getDimensions());
		}
	}


	@Test
	void longContextModelsSeePastFiveHundredTwelveTokens() throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(KnownEmbeddingModel.GTE_LARGE_EN_V1_5)) {
			String prefix = "immunotherapy trial ".repeat(300);
			float[] prefixOnly = model.embed(prefix);
			float[] withTail = model.embed(prefix + " unrelated renaissance painting in florence ".repeat(40));
			assertTrue(VectorUtil.cosineSimilarity(prefixOnly, withTail) < 0.9999f, "text past 512 tokens must change the embedding");
		}
	}

	@Test
	void codeModelRanksMatchingMethodFirst() throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(KnownEmbeddingModel.CODE_RANK_EMBED)) {
			float[] query = model.embedQuery("Calculate the n-th factorial");
			float[] factorial = model.embedPassage("public static long factorial(int n) {\n\treturn n <= 1 ? 1 : n * factorial(n - 1);\n}");
			float[] reverse = model.embedPassage("public static String reverse(String s) {\n\treturn new StringBuilder(s).reverse().toString();\n}");

			float matchScore = VectorUtil.cosineSimilarity(query, factorial);
			float otherScore = VectorUtil.cosineSimilarity(query, reverse);
			assertTrue(matchScore > otherScore, "factorial method should outscore string reversal (%f vs %f)".formatted(matchScore, otherScore));
		}
	}

	@Test
	void matryoshkaSlicesAreUnitVectors() throws Exception {
		try (TextEmbeddingModel model = TextEmbeddingModel.load(KnownEmbeddingModel.NOMIC_EMBED_TEXT_V1_5_256)) {
			float[] embedding = model.embedPassage("A study on non-small cell lung cancer therapy options.");
			assertEquals(256, embedding.length);
			double norm = 0;
			for (float v : embedding) {
				norm += v * v;
			}
			assertEquals(1.0, Math.sqrt(norm), 1e-4);
		}
	}

	@Test
	void precisionTheRepositoryDoesNotPublishFailsByName() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> TextEmbeddingModel.load(KnownEmbeddingModel.ALL_MINILM_L6_V2, ModelPrecision.FP16));
		assertTrue(e.getMessage().contains("<FP16>"), e.getMessage());
	}

	@Test
	void halfPrecisionIsRefusedWithoutAGpu() {
		assumeTrue(gpuCount() == 0, "a GPU is present, the half precision load is checked by halfPrecisionMatchesFloat32OnGpu");
		IllegalStateException e = assertThrows(IllegalStateException.class,
				() -> TextEmbeddingModel.load(KnownEmbeddingModel.GRANITE_EMBEDDING_ENGLISH_R2, ModelPrecision.FP16));
		assertTrue(e.getMessage().contains("GPU"), e.getMessage());
	}

	@Test
	void halfPrecisionMatchesFloat32OnGpu() throws Exception {
		assumeTrue(gpuCount() > 0, "half precision runs only on a GPU");
		List<String> texts = List.of("lung cancer immunotherapy", "A study on non-small cell lung cancer therapy options.",
				"The history of Renaissance painting in Florence.");
		List<float[]> full;
		try (TextEmbeddingModel model = TextEmbeddingModel.load(KnownEmbeddingModel.GRANITE_EMBEDDING_ENGLISH_R2)) {
			full = model.batchEmbed(texts);
		}
		try (TextEmbeddingModel model = TextEmbeddingModel.load(KnownEmbeddingModel.GRANITE_EMBEDDING_ENGLISH_R2, ModelPrecision.FP16)) {
			List<float[]> half = model.batchEmbed(texts);
			for (int i = 0; i < texts.size(); i++) {
				float cosine = VectorUtil.cosineSimilarity(full.get(i), half.get(i));
				assertTrue(cosine > 0.9999f, "text " + i + " has cosine " + cosine + " between the float32 and float16 graphs");
			}
		}
	}

	private static int gpuCount() {
		return Engine.getEngine("OnnxRuntime").getGpuCount();
	}
}
