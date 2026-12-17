package io.zulia.ai.embedding;

import java.util.Comparator;
import java.util.List;
import java.util.stream.IntStream;

/**
 * Caps one sub-batch of a batch embed. Inputs are sorted by length first, and a sub-batch ends at maxInputs, before its
 * padded size (input count times its longest input in characters) would pass maxPaddedChars, or before an input longer
 * than maxLengthRatio times the sub-batch's first input.
 */
public record SubBatchLimits(int maxInputs, int maxPaddedChars, double maxLengthRatio) {

	// Measured on 16 models from every KnownEmbeddingModel family on a 24 core CPU and an RTX A6000, with short code of
	// mixed length and PubMed abstracts of similar length. On CPU the compute per call decides, so small padded batches
	// win and a length ratio does not help. On GPU a wide batch keeps the device busy, which tiny models need most, but a
	// wide budget alone lets a sub-batch span short and long inputs and pad them all. The length ratio bounds that spread,
	// so one GPU preset stays within 11 percent of each model's best. A larger GPU may prefer a larger budget.

	/**
	 * Default for a model loaded on CPU.
	 */
	public static final SubBatchLimits CPU = new SubBatchLimits(64, 1024);

	/**
	 * Default for a model loaded on a GPU.
	 */
	public static final SubBatchLimits GPU = new SubBatchLimits(64, 32768, 1.5);

	public SubBatchLimits {
		if (maxInputs < 1) {
			throw new IllegalArgumentException("Sub-batch maxInputs must be at least 1, got " + maxInputs);
		}
		if (maxPaddedChars < 1) {
			throw new IllegalArgumentException("Sub-batch maxPaddedChars must be at least 1, got " + maxPaddedChars);
		}
		if (!(maxLengthRatio >= 1)) {
			throw new IllegalArgumentException("Sub-batch maxLengthRatio must be at least 1, got " + maxLengthRatio);
		}
	}

	/**
	 * Limits without a length ratio, so only the input count and the padded size end a sub-batch.
	 */
	public SubBatchLimits(int maxInputs, int maxPaddedChars) {
		this(maxInputs, maxPaddedChars, Double.POSITIVE_INFINITY);
	}

	/**
	 * Indexes of the texts in ascending length, the order sub-batches are cut in.
	 */
	public static int[] lengthOrder(List<String> texts) {
		return IntStream.range(0, texts.size()).boxed().sorted(Comparator.comparingInt(i -> texts.get(i).length())).mapToInt(Integer::intValue).toArray();
	}

	/**
	 * Finds the end of the sub-batch that starts at {@code start} of the length ordered texts. It ends at the input cap,
	 * before the padded size would pass the budget, or before an input past the length ratio. Inputs ascend in length, so
	 * the newest input sets the padded length of the whole sub-batch. An input over the budget on its own runs alone.
	 */
	public int subBatchEnd(List<String> texts, int[] order, int start) {
		double maxLength = maxLengthRatio * Math.max(1, texts.get(order[start]).length());
		int end = start + 1;
		while (end < order.length && end - start < maxInputs) {
			int length = texts.get(order[end]).length();
			if (length > maxLength || (long) (end - start + 1) * length > maxPaddedChars) {
				break;
			}
			end++;
		}
		return end;
	}
}
