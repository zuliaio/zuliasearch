package io.zulia.client.command.builder;

import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.FetchType;

import java.util.Collection;

/**
 * Settings for how documents are returned, shared by searches and fetches.
 */
public interface DocumentOptions {

	DocumentOptions setResultFetchType(FetchType resultFetchType);

	DocumentOptions addDocumentField(String documentField);

	DocumentOptions addDocumentFields(Collection<String> documentFields);

	DocumentOptions addDocumentMaskedField(String documentMaskedField);

	DocumentOptions addDocumentMaskedFields(Collection<String> documentMaskedFields);

	DocumentOptions setRealtime(boolean realtime);

	DocumentOptions setPrimaryReplicaSettings(PrimaryReplicaSettings primaryReplicaSettings);

}
