package io.zulia.server.node;

import io.micronaut.context.annotation.Bean;
import io.micronaut.runtime.Micronaut;
import io.micronaut.runtime.server.EmbeddedServer;
import io.zulia.server.config.NodeService;
import io.zulia.server.config.ZuliaConfig;
import io.zulia.server.connection.server.ZuliaServiceServer;
import io.zulia.server.index.ZuliaIndexManager;
import io.zulia.server.rest.ZuliaRESTService;
import io.zulia.util.NodeKey;
import io.zulia.util.ZuliaVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Map;
import java.util.Timer;

import static io.zulia.message.ZuliaBase.Node;

@Bean
public class ZuliaNode {

	private static final Logger LOG = LoggerFactory.getLogger(ZuliaNode.class);
	private final ZuliaIndexManager indexManager;
	private final ZuliaServiceServer zuliaServiceServer;
	private final Timer membershipTimer;
	private final NodeService nodeService;
	private final ZuliaConfig zuliaConfig;
	// start and shutdown take turns, so a shutdown waits for a start in progress and then stops all of it
	private final Object lifecycleLock = new Object();
	private volatile EmbeddedServer restServer;
	// true from the moment a start begins until a shutdown ends, guarded by lifecycleLock
	private boolean stopOnExit;

	public ZuliaNode(ZuliaConfig zuliaConfig, NodeService nodeService) throws Exception {

		this.zuliaConfig = zuliaConfig;
		this.nodeService = nodeService;
		this.indexManager = new ZuliaIndexManager(zuliaConfig, nodeService);

		this.zuliaServiceServer = new ZuliaServiceServer(zuliaConfig, indexManager);

		membershipTimer = new Timer();

		Runtime.getRuntime().addShutdownHook(new Thread(() -> {
			synchronized (lifecycleLock) {
				if (stopOnExit) {
					shutdown();
				}
			}
		}));

	}

	public static boolean isEqual(Node node1, Node node2) {
		return NodeKey.of(node1).equals(NodeKey.of(node2));
	}

	public static Node nodeFromConfig(ZuliaConfig zuliaConfig) {
		return Node.newBuilder().setServerAddress(zuliaConfig.getServerAddress()).setServicePort(zuliaConfig.getServicePort())
				.setRestPort(zuliaConfig.getRestPort()).setVersion(ZuliaVersion.getVersion()).build();
	}

	public void start() throws Exception {
		start(true);
	}

	public void start(boolean startREST) throws Exception {
		synchronized (lifecycleLock) {
			// set first, so a node that is still starting or that failed to start is also stopped when the JVM exits
			stopOnExit = true;
			startService();
		}
		if (startREST) {
			// Outside the lock. Micronaut exits the JVM itself when its start fails, and the shutdown hook
			// would then wait for a lock held by the thread that waits for the hook.
			startMicronautServer();
		}
		LOG.info("{}:{} started", zuliaConfig.getServerAddress(), zuliaConfig.getServicePort());
	}

	private void startService() throws Exception {
		LOG.info("{}:{} starting", zuliaConfig.getServerAddress(), zuliaConfig.getServicePort());
		MembershipTask membershipTask = new MembershipTask(zuliaConfig, nodeService) {

			@Override
			protected void handleNodeRemove(Collection<Node> currentOtherNodesActive, Node removedNode) {
				indexManager.handleNodeRemoved(currentOtherNodesActive, removedNode);
			}

			@Override
			protected void handleNodeAdded(Collection<Node> currentOtherNodesActive, Node newNode) {
				indexManager.handleNodeAdded(currentOtherNodesActive, newNode);
			}
		};
		// read-only membership pass: learn the cluster for internal routing, but do not advertise
		// this node until it can actually serve. Publishing the heartbeat before indexes load and
		// the service port binds makes peers route to a dead port, failing every federated request
		// that touches this node's shards instead of letting replicas on live nodes answer.
		membershipTask.run();

		membershipTimer.scheduleAtFixedRate(membershipTask, 1000, 1000);

		indexManager.init();
		zuliaServiceServer.start();

		// indexes are loaded and the service port is listening, now advertise to the cluster
		membershipTask.startAdvertising();
		membershipTask.run();
	}

	private void startMicronautServer() {
		Map<String, Object> properties = Map.of("micronaut.server.host", zuliaConfig.getServerAddress(), "micronaut.server.port",
				zuliaConfig.getRestPort());
		// looked up while the context runs, since Micronaut's own shutdown hook can close the context before this node stops
		restServer = Micronaut.build((String) null).mainClass(ZuliaRESTService.class).properties(properties).singletons(this).start()
				.getBean(EmbeddedServer.class);
	}

	public void shutdown() {
		synchronized (lifecycleLock) {
			stop();
			stopOnExit = false;
		}
	}

	private void stop() {
		LOG.info("{}:{} stopping", zuliaConfig.getServerAddress(), zuliaConfig.getServicePort());
		membershipTimer.cancel();
		removeHeartbeat();
		zuliaServiceServer.shutdown();
		indexManager.shutdown();
		if (restServer != null) {
			try {
				// Stop on a separate thread to preserve the context classloader, but wait for it to finish:
				// until Micronaut actually stops, the REST port stays bound, and a fast restart on the same
				// port (e.g. back-to-back tests) fails with "address already in use".
				Thread thread = new Thread(this::stopMicronautServer);
				thread.setContextClassLoader(getClass().getClassLoader());
				thread.start();
				thread.join(15_000L);
				if (thread.isAlive()) {
					LOG.warn("Micronaut REST server did not stop within 15s for {}:{}", zuliaConfig.getServerAddress(), zuliaConfig.getRestPort());
				}
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			catch (Exception e) {
				LOG.error("Failed to stop Micronaut", e);
			}
		}

		LOG.info("{}:{} stopped", zuliaConfig.getServerAddress(), zuliaConfig.getServicePort());
	}

	private void removeHeartbeat() {
		try {
			nodeService.removeHeartbeat(zuliaConfig.getServerAddress(), zuliaConfig.getServicePort());
		}
		catch (Exception e) {
			// Only a courtesy to the other nodes, which drop this one once its heartbeat is old. The indexes must still commit.
			LOG.error("Failed to remove the heartbeat of {}:{}, continuing to stop", zuliaConfig.getServerAddress(), zuliaConfig.getServicePort(), e);
		}
	}

	private void stopMicronautServer() {
		try {
			Thread.sleep(500L);
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
		// stopping only the context returns before the port is closed, and a node started on that port right away fails
		restServer.stop();
	}

	public ZuliaIndexManager getIndexManager() {
		return indexManager;
	}

	public ZuliaConfig getZuliaConfig() {
		return zuliaConfig;
	}
}
