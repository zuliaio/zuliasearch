package io.zulia.ai.embedding;

/**
 * Numeric precision of the ONNX graph a model loads. Each precision is its own file in the model repository, and
 * {@link EmbeddingModelConfig#precisions()} lists the ones a repository publishes.
 */
public enum ModelPrecision {

	FP32("model"),

	/** Half precision on the hidden path with float32 inputs and output. Runs on a GPU only. */
	FP16("model_fp16");

	private final String fileStem;

	ModelPrecision(String fileStem) {
		this.fileStem = fileStem;
	}

	/** File name without the extension, which is also the model name DJL resolves to the file. */
	public String fileStem() {
		return fileStem;
	}

	public String onnxFileName() {
		return fileStem + ".onnx";
	}
}
