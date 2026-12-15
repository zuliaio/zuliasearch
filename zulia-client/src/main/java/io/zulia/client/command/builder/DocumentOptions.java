package io.zulia.client.command.builder;

import java.util.Collection;

/**
 * Settings for how documents are returned, shared by searches and fetches so the same field rules can be applied to either
 */
public interface DocumentOptions {

	DocumentOptions addDocumentField(String documentField);

	DocumentOptions addDocumentFields(Collection<String> documentFields);

	DocumentOptions addDocumentMaskedField(String documentMaskedField);

	DocumentOptions addDocumentMaskedFields(Collection<String> documentMaskedFields);

	DocumentOptions setRealtime(boolean realtime);

}
