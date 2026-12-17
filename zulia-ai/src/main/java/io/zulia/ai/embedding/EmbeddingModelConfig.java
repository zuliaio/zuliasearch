package io.zulia.ai.embedding;

import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

public record EmbeddingModelConfig(String modelUrl, int dimensions, String queryPrefix, String passagePrefix, Integer truncateDimensions,
								   boolean includeTokenTypes, String poolingMode, int maxTokens, Set<ModelPrecision> precisions,
                                   SubBatchLimits subBatchLimits) {

	public EmbeddingModelConfig {
		if (precisions == null || precisions.isEmpty()) {
			throw new IllegalArgumentException("Model <" + modelUrl + "> must publish at least one precision, got <" + precisions + ">");
		}
		precisions = Set.copyOf(EnumSet.copyOf(precisions));
	}

	/** Sequence length most BERT style encoders were trained with, and the DJL tokenizer default. */
	public static final int DEFAULT_MAX_TOKENS = 512;

	public static Builder builder(String modelUrl, int dimensions) {
		return new Builder(modelUrl, dimensions);
	}

	public int outputDimensions() {
		return truncateDimensions != null ? truncateDimensions : dimensions;
	}

	public String poolingModeOrDefault() {
		return poolingMode != null ? poolingMode : "mean";
	}

	public static class Builder {

		private final String modelUrl;
		private final int dimensions;
		private String queryPrefix = "";
		private String passagePrefix = "";
		private Integer truncateDimensions;
		private boolean includeTokenTypes;
		private String poolingMode;
		private int maxTokens = DEFAULT_MAX_TOKENS;
		private Set<ModelPrecision> precisions = EnumSet.of(ModelPrecision.FP32);
		private SubBatchLimits subBatchLimits;

		private Builder(String modelUrl, int dimensions) {
			this.modelUrl = modelUrl;
			this.dimensions = dimensions;
		}

		public Builder prefixes(String queryPrefix, String passagePrefix) {
			this.queryPrefix = queryPrefix;
			this.passagePrefix = passagePrefix;
			return this;
		}

		public Builder truncateDimensions(int truncateDimensions) {
			this.truncateDimensions = truncateDimensions;
			return this;
		}

		public Builder includeTokenTypes(boolean includeTokenTypes) {
			this.includeTokenTypes = includeTokenTypes;
			return this;
		}

		public Builder poolingMode(String poolingMode) {
			this.poolingMode = poolingMode;
			return this;
		}

		/** Longest input in tokens the model accepts. Longer inputs are truncated to this length. */
		public Builder maxTokens(int maxTokens) {
			this.maxTokens = maxTokens;
			return this;
		}

		/** The ONNX graphs the repository publishes, one file per precision. Defaults to FP32 only. */
		public Builder precisions(ModelPrecision first, ModelPrecision... rest) {
			this.precisions = EnumSet.of(first, rest);
			return this;
		}

		/**
		 * Default sub-batch limits for this model's batch embeds. When unset the model uses {@link SubBatchLimits#CPU} or
		 * {@link SubBatchLimits#GPU} for the device it loads on.
		 */
		public Builder subBatchLimits(SubBatchLimits subBatchLimits) {
			this.subBatchLimits = Objects.requireNonNull(subBatchLimits, "Sub-batch limits must not be null for model " + modelUrl);
			return this;
		}

		public EmbeddingModelConfig build() {
			return new EmbeddingModelConfig(modelUrl, dimensions, queryPrefix, passagePrefix, truncateDimensions, includeTokenTypes, poolingMode, maxTokens,
					precisions, subBatchLimits);
		}
	}
}
