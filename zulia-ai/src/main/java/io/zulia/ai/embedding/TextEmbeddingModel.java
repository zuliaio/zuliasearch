package io.zulia.ai.embedding;

import ai.djl.MalformedModelException;
import ai.djl.engine.Engine;
import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
import ai.djl.huggingface.translator.TextEmbeddingTranslator;
import ai.djl.inference.Predictor;
import ai.djl.repository.zoo.Criteria;
import ai.djl.repository.zoo.ModelNotFoundException;
import ai.djl.repository.zoo.ZooModel;
import ai.djl.translate.TranslateException;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

public class TextEmbeddingModel implements AutoCloseable {

	private static final double LAYER_NORM_EPSILON = 1e-5;

	private final ZooModel<String, float[]> model;
	private final EmbeddingModelConfig config;
	private final SubBatchLimits defaultSubBatchLimits;

	private TextEmbeddingModel(ZooModel<String, float[]> model, EmbeddingModelConfig config) {
		this.model = model;
		this.config = config;
		if (config.subBatchLimits() != null) {
			this.defaultSubBatchLimits = config.subBatchLimits();
		}
		else {
			this.defaultSubBatchLimits = model.getNDManager().getDevice().isGpu() ? SubBatchLimits.GPU : SubBatchLimits.CPU;
		}
	}

	public static TextEmbeddingModel load(KnownEmbeddingModel knownModel) throws ModelNotFoundException, MalformedModelException, IOException {
		return load(knownModel.getConfig());
	}

	public static TextEmbeddingModel load(KnownEmbeddingModel knownModel, ModelPrecision precision)
			throws ModelNotFoundException, MalformedModelException, IOException {
		return load(knownModel.getConfig(), precision);
	}

	public static TextEmbeddingModel load(EmbeddingModelConfig config) throws ModelNotFoundException, MalformedModelException, IOException {
		return load(config, ModelPrecision.FP32);
	}

	public static TextEmbeddingModel load(EmbeddingModelConfig config, ModelPrecision precision)
			throws ModelNotFoundException, MalformedModelException, IOException {
		if (!config.precisions().contains(precision)) {
			throw new IllegalArgumentException(
					"Model <" + config.modelUrl() + "> publishes no <" + precision + "> ONNX graph, it publishes " + config.precisions());
		}
		if (config.modelUrl().startsWith("djl://")) {
			return loadFromZoo(config);
		}
		// ONNX Runtime's CPU kernels for half precision are far slower than float32, so a CPU run is refused rather than left to crawl
		if (precision == ModelPrecision.FP16 && Engine.getEngine("OnnxRuntime").getGpuCount() == 0) {
			throw new IllegalStateException("Model <" + config.modelUrl()
					+ "> was asked for <FP16>, which runs only on a GPU, but ONNX Runtime found none. Load <FP32> on CPU, or put the onnxruntime_gpu library and CUDA on the path");
		}
		return loadFromHuggingFace(config, precision);
	}

	private static TextEmbeddingModel loadFromZoo(EmbeddingModelConfig config) throws ModelNotFoundException, MalformedModelException, IOException {
		Criteria<String, float[]> criteria = Criteria.builder()
				.setTypes(String.class, float[].class)
				.optModelUrls(config.modelUrl())
				.optEngine("OnnxRuntime")
				.build();

		ZooModel<String, float[]> model = criteria.loadModel();
		return new TextEmbeddingModel(model, config);
	}

	private static TextEmbeddingModel loadFromHuggingFace(EmbeddingModelConfig config, ModelPrecision precision)
			throws ModelNotFoundException, MalformedModelException, IOException {
		Path modelDir = HuggingFaceModelDownloader.downloadModel(config.modelUrl(), precision);

		HuggingFaceTokenizer tokenizer = ModelTokenizers.forModel(modelDir, config.maxTokens());

		// a Matryoshka slice is normalized after truncation in truncate(), the full vector is normalized here
		TextEmbeddingTranslator translator = TextEmbeddingTranslator.builder(tokenizer)
				.optPoolingMode(config.poolingModeOrDefault())
				.optNormalize(config.truncateDimensions() == null)
				.optIncludeTokenTypes(config.includeTokenTypes())
				.build();

		Criteria<String, float[]> criteria = Criteria.builder()
				.setTypes(String.class, float[].class)
				.optModelPath(modelDir)
				.optModelName(precision.fileStem())
				.optEngine("OnnxRuntime")
				.optTranslator(new NamedInputTranslator<>(translator))
				.build();

		ZooModel<String, float[]> model = criteria.loadModel();
		return new TextEmbeddingModel(model, config);
	}

	public float[] embed(String text) throws TranslateException {
		try (Predictor<String, float[]> predictor = model.newPredictor()) {
			return truncate(predictor.predict(text));
		}
	}

	public float[] embedQuery(String text) throws TranslateException {
		return embed(config.queryPrefix() + text);
	}

	public float[] embedPassage(String text) throws TranslateException {
		return embed(config.passagePrefix() + text);
	}

	/**
	 * Embeds the texts in sub-batches capped by {@link #getDefaultSubBatchLimits()}.
	 */
	public List<float[]> batchEmbed(List<String> texts) throws TranslateException {
		return batchEmbed(texts, defaultSubBatchLimits);
	}

	/**
	 * Embeds the texts in length order and returns the vectors in the caller's order. A batch is padded to its longest
	 * input, so length sorted sub-batches skip most of the padding a mixed length batch would compute.
	 */
	public List<float[]> batchEmbed(List<String> texts, SubBatchLimits limits) throws TranslateException {
		Objects.requireNonNull(limits, "Sub-batch limits must not be null");
		int[] order = SubBatchLimits.lengthOrder(texts);
		float[][] results = new float[texts.size()][];
		try (Predictor<String, float[]> predictor = model.newPredictor()) {
			int start = 0;
			while (start < order.length) {
				int end = limits.subBatchEnd(texts, order, start);
				List<String> subBatch = new ArrayList<>(end - start);
				for (int k = start; k < end; k++) {
					subBatch.add(texts.get(order[k]));
				}
				List<float[]> embedded = predictor.batchPredict(subBatch);
				for (int k = start; k < end; k++) {
					results[order[k]] = truncate(embedded.get(k - start));
				}
				start = end;
			}
		}
		return Arrays.asList(results);
	}

	public List<float[]> batchEmbedQuery(List<String> texts) throws TranslateException {
		return batchEmbedQuery(texts, defaultSubBatchLimits);
	}

	public List<float[]> batchEmbedQuery(List<String> texts, SubBatchLimits limits) throws TranslateException {
		return batchEmbed(prefixed(config.queryPrefix(), texts), limits);
	}

	public List<float[]> batchEmbedPassage(List<String> texts) throws TranslateException {
		return batchEmbedPassage(texts, defaultSubBatchLimits);
	}

	public List<float[]> batchEmbedPassage(List<String> texts, SubBatchLimits limits) throws TranslateException {
		return batchEmbed(prefixed(config.passagePrefix(), texts), limits);
	}

	private static List<String> prefixed(String prefix, List<String> texts) {
		List<String> prefixed = new ArrayList<>(texts.size());
		for (String text : texts) {
			prefixed.add(prefix + text);
		}
		return prefixed;
	}

	public Predictor<String, float[]> newPredictor() {
		return model.newPredictor();
	}

	public int getDimensions() {
		return config.outputDimensions();
	}

	/**
	 * The config's sub-batch limits when set, otherwise the default for the device the model loaded on.
	 */
	public SubBatchLimits getDefaultSubBatchLimits() {
		return defaultSubBatchLimits;
	}

	public EmbeddingModelConfig getConfig() {
		return config;
	}

	/**
	 * Matryoshka truncation as the Nomic model card prescribes: layer norm over the full vector, take the
	 * leading dimensions, then L2 normalize the slice so it is a unit vector for dot product scoring.
	 */
	private float[] truncate(float[] vector) {
		if (config.truncateDimensions() == null || vector.length <= config.truncateDimensions()) {
			return vector;
		}
		double mean = 0;
		for (float v : vector) {
			mean += v;
		}
		mean /= vector.length;
		double variance = 0;
		for (float v : vector) {
			variance += (v - mean) * (v - mean);
		}
		variance /= vector.length;
		double scale = 1.0 / Math.sqrt(variance + LAYER_NORM_EPSILON);

		float[] sliced = new float[config.truncateDimensions()];
		double norm = 0;
		for (int i = 0; i < sliced.length; i++) {
			sliced[i] = (float) ((vector[i] - mean) * scale);
			norm += sliced[i] * sliced[i];
		}
		norm = Math.sqrt(norm);
		if (norm > 0) {
			for (int i = 0; i < sliced.length; i++) {
				sliced[i] /= (float) norm;
			}
		}
		return sliced;
	}

	@Override
	public void close() {
		model.close();
	}

}
