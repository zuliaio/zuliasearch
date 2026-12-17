package io.zulia.client.command.builder;

import io.zulia.message.ZuliaBase.PrimaryReplicaSettings;
import io.zulia.message.ZuliaQuery.FetchType;
import io.zulia.message.ZuliaServiceOuterClass.BatchFetchGroup;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

public class BatchFetchGroupBuilder implements DocumentOptions {

	private final String indexName;
	private final Set<String> uniqueIds;
	private FetchType resultFetchType = FetchType.FULL;
	private FetchType associatedFetchType = FetchType.NONE;
	private String filename = "";
	private Set<String> documentFields = Collections.emptySet();
	private Set<String> documentMaskedFields = Collections.emptySet();
	private boolean realtime;
	private PrimaryReplicaSettings primaryReplicaSettings = PrimaryReplicaSettings.PRIMARY_ONLY;

	public BatchFetchGroupBuilder(String indexName, Collection<String> uniqueIds) {
		this.indexName = indexName;
		this.uniqueIds = new LinkedHashSet<>(uniqueIds);
	}

	@Override
	public BatchFetchGroupBuilder setResultFetchType(FetchType resultFetchType) {
		this.resultFetchType = resultFetchType;
		return this;
	}

	public BatchFetchGroupBuilder setAssociatedFetchType(FetchType associatedFetchType) {
		this.associatedFetchType = associatedFetchType;
		return this;
	}

	public BatchFetchGroupBuilder setFilename(String filename) {
		this.filename = filename;
		return this;
	}

	@Override
	public BatchFetchGroupBuilder addDocumentField(String documentField) {
		if (documentFields.isEmpty()) {
			documentFields = new LinkedHashSet<>();
		}
		documentFields.add(documentField);
		return this;
	}

	@Override
	public BatchFetchGroupBuilder addDocumentFields(Collection<String> documentFields) {
		if (this.documentFields.isEmpty()) {
			this.documentFields = new LinkedHashSet<>();
		}
		this.documentFields.addAll(documentFields);
		return this;
	}

	@Override
	public BatchFetchGroupBuilder addDocumentMaskedField(String documentMaskedField) {
		if (documentMaskedFields.isEmpty()) {
			documentMaskedFields = new LinkedHashSet<>();
		}
		documentMaskedFields.add(documentMaskedField);
		return this;
	}

	@Override
	public BatchFetchGroupBuilder addDocumentMaskedFields(Collection<String> documentMaskedFields) {
		if (this.documentMaskedFields.isEmpty()) {
			this.documentMaskedFields = new LinkedHashSet<>();
		}
		this.documentMaskedFields.addAll(documentMaskedFields);
		return this;
	}

	@Override
	public BatchFetchGroupBuilder setRealtime(boolean realtime) {
		this.realtime = realtime;
		return this;
	}

	@Override
	public BatchFetchGroupBuilder setPrimaryReplicaSettings(PrimaryReplicaSettings primaryReplicaSettings) {
		this.primaryReplicaSettings = primaryReplicaSettings;
		return this;
	}

	public BatchFetchGroup build() {
		BatchFetchGroup.Builder builder = BatchFetchGroup.newBuilder();
		builder.setIndexName(indexName);
		builder.addAllUniqueId(uniqueIds);
		builder.setResultFetchType(resultFetchType);
		builder.setAssociatedFetchType(associatedFetchType);
		builder.setFilename(filename);
		builder.addAllDocumentFields(documentFields);
		builder.addAllDocumentMaskedFields(documentMaskedFields);
		builder.setRealtime(realtime);
		builder.setPrimaryReplicaSettings(primaryReplicaSettings);
		return builder.build();
	}
}
