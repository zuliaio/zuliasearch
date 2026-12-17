package io.zulia.ai.embedding;

public enum KnownEmbeddingModel {

	// E5 English models - asymmetric (query/passage prefixes), mean pooling
	E5_SMALL_V2(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/intfloat/e5-small-v2", 384)
			.prefixes("query: ", "passage: ").build()),

	E5_BASE_V2(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/intfloat/e5-base-v2", 768)
			.prefixes("query: ", "passage: ").build()),

	E5_LARGE_V2(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/intfloat/e5-large-v2", 1024)
			.prefixes("query: ", "passage: ").build()),

	// E5 Multilingual models - asymmetric, 100+ languages, mean pooling
	MULTILINGUAL_E5_SMALL(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/intfloat/multilingual-e5-small", 384)
			.prefixes("query: ", "passage: ").build()),

	MULTILINGUAL_E5_BASE(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/intfloat/multilingual-e5-base", 768)
			.prefixes("query: ", "passage: ").build()),

	MULTILINGUAL_E5_LARGE(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/intfloat/multilingual-e5-large", 1024)
			.prefixes("query: ", "passage: ").build()),

	// Sentence Transformers - symmetric, general purpose, mean pooling
	ALL_MINILM_L6_V2(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/sentence-transformers/all-MiniLM-L6-v2", 384).build()),

	// Biomedical domain - symmetric, mean pooling
	PUBMEDBERT(EmbeddingModelConfig.builder("djl://ai.djl.huggingface.onnxruntime/NeuML/pubmedbert-base-embeddings", 768).build()),

	// Jina v2 - symmetric, 8192 token context, mean pooling
	// Loaded from the upstream repo: the DJL model zoo conversion of this model produces degraded embeddings
	JINA_SMALL_EN_V2(EmbeddingModelConfig.builder("https://huggingface.co/jinaai/jina-embeddings-v2-small-en", 512)
			.includeTokenTypes(true).maxTokens(8192).build()),

	JINA_BASE_EN_V2(EmbeddingModelConfig.builder("https://huggingface.co/jinaai/jina-embeddings-v2-base-en", 768)
			.includeTokenTypes(true).maxTokens(8192).build()),

	// BGE English models - instruction-tuned, CLS pooling
	BGE_SMALL_EN_V1_5(EmbeddingModelConfig.builder("https://huggingface.co/BAAI/bge-small-en-v1.5", 384)
			.prefixes("Represent this sentence for searching relevant passages: ", "")
			.includeTokenTypes(true).poolingMode("cls").build()),

	BGE_BASE_EN_V1_5(EmbeddingModelConfig.builder("https://huggingface.co/BAAI/bge-base-en-v1.5", 768)
			.prefixes("Represent this sentence for searching relevant passages: ", "")
			.includeTokenTypes(true).poolingMode("cls").build()),

	BGE_LARGE_EN_V1_5(EmbeddingModelConfig.builder("https://huggingface.co/BAAI/bge-large-en-v1.5", 1024)
			.prefixes("Represent this sentence for searching relevant passages: ", "")
			.includeTokenTypes(true).poolingMode("cls").build()),

	// GTE English v1.5 - retrieval-optimized, 8192 token context, CLS pooling, no prefixes, Apache 2.0 license
	GTE_LARGE_EN_V1_5(EmbeddingModelConfig.builder("https://huggingface.co/Alibaba-NLP/gte-large-en-v1.5", 1024)
			.includeTokenTypes(true).poolingMode("cls").maxTokens(8192).precisions(ModelPrecision.FP32, ModelPrecision.FP16).build()),

	// Nomic Embed - 8192 token context, Matryoshka support, Apache 2.0 license, mean pooling
	// No FP16: the repo's model_fp16.onnx computes rotary positions in float16 and fails past 2,048 tokens.
	NOMIC_EMBED_TEXT_V1_5(EmbeddingModelConfig.builder("https://huggingface.co/nomic-ai/nomic-embed-text-v1.5", 768)
			.prefixes("search_query: ", "search_document: ")
			.includeTokenTypes(true).maxTokens(8192).build()),

	NOMIC_EMBED_TEXT_V1_5_512(EmbeddingModelConfig.builder("https://huggingface.co/nomic-ai/nomic-embed-text-v1.5", 768)
			.prefixes("search_query: ", "search_document: ")
			.includeTokenTypes(true).maxTokens(8192).truncateDimensions(512).build()),

	NOMIC_EMBED_TEXT_V1_5_256(EmbeddingModelConfig.builder("https://huggingface.co/nomic-ai/nomic-embed-text-v1.5", 768)
			.prefixes("search_query: ", "search_document: ")
			.includeTokenTypes(true).maxTokens(8192).truncateDimensions(256).build()),

	// Snowflake Arctic Embed v2.0 - retrieval-optimized, CLS pooling, 8192 token context, "query: " prefix on queries only
	SNOWFLAKE_ARCTIC_EMBED_M_V2(EmbeddingModelConfig.builder("https://huggingface.co/Snowflake/snowflake-arctic-embed-m-v2.0", 768)
			.prefixes("query: ", "")
			.poolingMode("cls").maxTokens(8192).precisions(ModelPrecision.FP32, ModelPrecision.FP16).build()),

	// Bioclinical ModernBERT - biomedical/clinical domain, mean pooling, 8192 token context
	BIOCLINICAL_MODERNBERT(EmbeddingModelConfig.builder("https://huggingface.co/zuliaio/bioclinical-modernbert-base-embeddings-onnx", 768)
			.maxTokens(8192).precisions(ModelPrecision.FP32, ModelPrecision.FP16).build()),

	// SPECTER - scientific document similarity trained on citation links, symmetric, CLS pooling, 512 token context
	// Trained on "title[SEP]abstract" input. Pass the title and abstract joined by the tokenizer separator for best results.
	SPECTER(EmbeddingModelConfig.builder("https://huggingface.co/sentence-transformers/allenai-specter", 768)
			.includeTokenTypes(true).poolingMode("cls").build()),

	// SPECTER2 with the proximity adapter - successor to SPECTER for document similarity, symmetric, CLS pooling, 512 token context
	// Same "title[SEP]abstract" input convention as SPECTER. The export script lives in the Hugging Face repo next to the model.
	SPECTER2(EmbeddingModelConfig.builder("https://huggingface.co/zuliaio/specter2-proximity-onnx", 768)
			.includeTokenTypes(true).poolingMode("cls").precisions(ModelPrecision.FP32, ModelPrecision.FP16).build()),

	// GTE ModernBERT base - retrieval-optimized, 8192 token context, CLS pooling, no prefixes, Apache 2.0 license
	GTE_MODERNBERT_BASE(EmbeddingModelConfig.builder("https://huggingface.co/Alibaba-NLP/gte-modernbert-base", 768)
			.poolingMode("cls").maxTokens(8192).build()),

	// Granite Embedding English R2 - IBM, ModernBERT, retrieval-optimized, 8192 token context, CLS pooling, no prefixes, Apache 2.0 license
	// IBM publishes no ONNX graph, so this points at a float32 export whose output is only the CLS token, which CLS pooling reads unchanged.
	// The repo also has an fp16 graph for GPUs (about twice the speed, min cosine 0.9999963 to float32). The export scripts live next to the models.
	GRANITE_EMBEDDING_ENGLISH_R2(EmbeddingModelConfig.builder("https://huggingface.co/zuliaio/granite-embedding-english-r2-onnx", 768)
			.poolingMode("cls").maxTokens(8192).precisions(ModelPrecision.FP32, ModelPrecision.FP16).build()),

	// Multilingual E5 large instruct - instruction-conditioned queries, unprefixed passages, mean pooling, 512 token context, MIT license
	MULTILINGUAL_E5_LARGE_INSTRUCT(EmbeddingModelConfig.builder("https://huggingface.co/intfloat/multilingual-e5-large-instruct", 1024)
			.prefixes("Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery: ", "")
			.build()),

	// CodeRankEmbed - natural language to code retrieval, NomicBERT, CLS pooling, 8192 token context, MIT license
	// Queries require the instruction prefix, code passages take none. The export script lives in the Hugging Face repo next to the model.
	CODE_RANK_EMBED(EmbeddingModelConfig.builder("https://huggingface.co/zuliaio/coderankembed-onnx", 768)
			.prefixes("Represent this query for searching relevant code: ", "")
			.includeTokenTypes(true).poolingMode("cls").maxTokens(8192).precisions(ModelPrecision.FP32, ModelPrecision.FP16).build());

	private final EmbeddingModelConfig config;

	KnownEmbeddingModel(EmbeddingModelConfig config) {
		this.config = config;
	}

	public EmbeddingModelConfig getConfig() {
		return config;
	}

}
