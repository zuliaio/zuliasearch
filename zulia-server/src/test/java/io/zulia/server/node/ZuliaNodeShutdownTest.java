package io.zulia.server.node;

import io.zulia.DefaultAnalyzers;
import io.zulia.client.command.Store;
import io.zulia.client.command.builder.MatchAllQuery;
import io.zulia.client.command.builder.Search;
import io.zulia.client.config.ClientIndexConfig;
import io.zulia.client.config.ZuliaPoolConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.fields.FieldConfigBuilder;
import io.zulia.server.config.NodeService;
import io.zulia.server.config.ZuliaConfig;
import io.zulia.server.config.single.SingleNodeService;
import org.bson.Document;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;

public class ZuliaNodeShutdownTest {

	private static final String INDEX = "shutdownCommit";
	private static final int DOCUMENTS = 10;

	private static int freePort() throws IOException {
		try (ServerSocket socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	private static ZuliaWorkPool createClient(ZuliaConfig zuliaConfig) {
		return new ZuliaWorkPool(new ZuliaPoolConfig().addNode(ZuliaNode.nodeFromConfig(zuliaConfig)));
	}

	/**
	 * Stands in for a cluster node whose MongoDB is down when the node stops.
	 */
	private static NodeService failingToRemoveHeartbeat(ZuliaConfig zuliaConfig) {
		return new SingleNodeService(zuliaConfig) {
			@Override
			public void removeHeartbeat(String serverAddress, int servicePort) {
				throw new IllegalStateException("The node database is down");
			}
		};
	}

	@Test
	public void storesAreCommittedWhenTheHeartbeatCannotBeRemoved(@TempDir Path tempDir) throws Exception {
		ZuliaConfig zuliaConfig = new ZuliaConfig();
		zuliaConfig.setServerAddress("localhost");
		zuliaConfig.setCluster(false);
		zuliaConfig.setDataPath(tempDir.toString());
		zuliaConfig.setServicePort(freePort());
		zuliaConfig.setRestPort(freePort());

		ZuliaNode node = new ZuliaNode(zuliaConfig, failingToRemoveHeartbeat(zuliaConfig));
		try {
			node.start(false);
			try (ZuliaWorkPool client = createClient(zuliaConfig)) {
				ClientIndexConfig indexConfig = new ClientIndexConfig().setIndexName(INDEX).setNumberOfShards(1);
				// longer than the test, so only the shutdown commits
				indexConfig.setIdleTimeWithoutCommit(600);
				indexConfig.addFieldConfig(FieldConfigBuilder.createString("title").indexAs(DefaultAnalyzers.STANDARD));
				client.createIndex(indexConfig);
				for (int i = 0; i < DOCUMENTS; i++) {
					client.store(new Store("id" + i, INDEX).setResultDocument(new Document("title", "title " + i)));
				}
			}
		}
		finally {
			node.shutdown();
		}

		ZuliaNode restarted = new ZuliaNode(zuliaConfig, new SingleNodeService(zuliaConfig));
		try {
			restarted.start(false);
			try (ZuliaWorkPool client = createClient(zuliaConfig)) {
				long found = client.search(new Search(INDEX).addQuery(new MatchAllQuery())).getTotalHits();
				Assertions.assertEquals(DOCUMENTS, found, "Documents stored before a shutdown that could not remove the heartbeat are gone after a restart");
			}
		}
		finally {
			restarted.shutdown();
		}
	}
}
