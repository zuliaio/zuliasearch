package io.zulia.client.pool;

import io.zulia.message.ZuliaIndex.IndexAlias;
import io.zulia.util.IndexAliasUtil;
import io.zulia.util.ShardUtil;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static io.zulia.message.ZuliaBase.Node;
import static io.zulia.message.ZuliaIndex.IndexShardMapping;
import static io.zulia.message.ZuliaIndex.ShardMapping;

public class IndexRouting {

	private final Random random = new Random();

	private final Map<String, IndexAlias> aliases;
	private final Map<String, Map<Integer, Node>> indexMapping;
	private final Map<String, Integer> shardCountMapping;

	public IndexRouting(List<IndexShardMapping> indexShardMappings, List<IndexAlias> indexAliases) {

		aliases = new HashMap<>();
		indexMapping = new HashMap<>();
		shardCountMapping = new HashMap<>();

		for (IndexAlias indexAlias : indexAliases) {
			aliases.put(indexAlias.getAliasName(), indexAlias);
		}

		for (IndexShardMapping ism : indexShardMappings) {
			Map<Integer, Node> segmentMapping = new HashMap<>();
			for (ShardMapping sg : ism.getShardMappingList()) {
				// TODO: Does this need to know primary or replica?
				segmentMapping.put(sg.getShardNumber(), sg.getPrimaryNode());
			}
			shardCountMapping.put(ism.getIndexName(), ism.getNumberOfShards());
			indexMapping.put(ism.getIndexName(), segmentMapping);
		}
	}

	/** Store, delete and fetch go to one index: the alias's write index, or its only index */
	public Node getNode(String indexName, String uniqueId) {

		IndexAlias alias = aliases.get(indexName);
		if (alias != null) {
			indexName = singleIndex(alias);
			if (indexName == null) {
				return null;
			}
		}

		Integer numberOfShards = shardCountMapping.get(indexName);
		if (numberOfShards == null) {
			return null;
		}

		Map<Integer, Node> shardMapping = indexMapping.get(indexName);

		if (shardMapping.isEmpty()) {
			return null;
		}

		int shardNumber = 0;
		if (numberOfShards > 1) {
			shardNumber = ShardUtil.findShardForUniqueId(uniqueId, numberOfShards);
		}

		return shardMapping.get(shardNumber);
	}

	public Node getRandomNode(String indexName) {
		return getRandomNode(List.of(indexName));
	}

	public Node getRandomNode(Collection<String> names) {

		Set<Node> allNodes = new HashSet<>();

		for (String name : names) {
			for (String indexName : resolve(name)) {
				Map<Integer, Node> shardMapping = indexMapping.get(indexName);
				if (shardMapping == null) {
					return null;
				}
				allNodes.addAll(shardMapping.values());
			}
		}

		if (allNodes.isEmpty()) {
			return null;
		}

		List<Node> allNodesList = new ArrayList<>(allNodes);

		int nodeIndex = random.nextInt(allNodesList.size());
		return allNodesList.get(nodeIndex);
	}

	private List<String> resolve(String name) {
		IndexAlias alias = aliases.get(name);
		return alias != null ? IndexAliasUtil.getIndexNames(alias) : List.of(name);
	}

	private static String singleIndex(IndexAlias alias) {
		if (!alias.getWriteIndex().isEmpty()) {
			return alias.getWriteIndex();
		}
		List<String> names = IndexAliasUtil.getIndexNames(alias);
		return names.size() == 1 ? names.getFirst() : null;
	}

}
