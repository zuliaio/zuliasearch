package io.zulia.server.test.node.shared;

import io.zulia.client.config.ZuliaPoolConfig;
import io.zulia.client.pool.ZuliaWorkPool;
import io.zulia.client.rest.ZuliaRESTClient;
import io.zulia.message.ZuliaBase;
import io.zulia.message.ZuliaServiceOuterClass.GetNodesRequest;
import io.zulia.server.cmd.zuliad.ZuliaDConfig;
import io.zulia.server.config.ZuliaConfig;
import io.zulia.server.config.cluster.MongoNodeService;
import io.zulia.server.config.cluster.MongoServer;
import io.zulia.server.node.ZuliaNode;
import io.zulia.server.test.mongo.MongoTestLauncher;
import io.zulia.server.util.MongoProvider;
import io.zulia.util.NodeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class TestHelper {
	private final static Logger LOG = LoggerFactory.getLogger(TestHelper.class);
	private static final String TEST_CLUSTER_NAME = "zuliaTest";
	private static final int BASE_PORT = Integer.getInteger("zulia.test.basePort", 20000);
	private static final String DATA_PATH = System.getProperty("zulia.test.dataPath", "/tmp/zuliaTest");
	private static final Duration MEMBERSHIP_TIMEOUT = Duration.ofSeconds(30);
	private static final Pattern MONGO_URL_PATTERN = Pattern.compile("([^:]+)://([^:]+):(\\d+)");
	private static final MongoNodeService NODE_SERVICE;
	private static final List<ZuliaNode> ZULIA_NODES = new ArrayList<>();

	static {

		ZuliaDConfig.setLuceneStatic();

		// Embedded MongoDB and the shared MongoClient are owned by MongoTestLauncher
		// (a JUnit LauncherSessionListener); both are ready before the first test runs.
		MongoProvider.getMongoClient().getDatabase(TEST_CLUSTER_NAME).drop();

		NODE_SERVICE = new MongoNodeService(MongoProvider.getMongoClient(), TEST_CLUSTER_NAME);

		clearData();

	}

	private static void clearData() {
		try {
			Path dataPath = Paths.get(DATA_PATH);

			if (Files.exists(dataPath)) {
				try (Stream<Path> walk = Files.walk(dataPath)) {
					walk.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
				}
			}
			Files.createDirectories(dataPath);
		}
		catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	private static String getMongoServer() {
		return System.getProperty(MongoTestLauncher.MONGO_SERVER_PROPERTY);
	}

	public static ZuliaRESTClient createRESTClient() {
		for (ZuliaNode zuliaNode : ZULIA_NODES) {
			return new ZuliaRESTClient("http://" + zuliaNode.getZuliaConfig().getServerAddress() + ":" + zuliaNode.getZuliaConfig().getRestPort());
		}
		throw new RuntimeException("No nodes are defined, ");
	}

	public static ZuliaWorkPool createClient() {

		ZuliaPoolConfig zuliaPoolConfig = new ZuliaPoolConfig();
		for (ZuliaBase.Node node : NODE_SERVICE.getNodes()) {
			zuliaPoolConfig.addNode(node);
		}

		return new ZuliaWorkPool(zuliaPoolConfig);

	}

	public static List<ZuliaNode> getZuliaNodes() {
		return List.copyOf(ZULIA_NODES);
	}

	public static void startNodes(boolean startRest) throws Exception {
		startNodes(startRest, null);
	}

	public static void startNodes(boolean startRest, java.util.function.Consumer<ZuliaConfig> configCustomizer) throws Exception {
		LOG.info("Starting {} Nodes", NODE_SERVICE.getNodes().size());
		int i = 0;
		for (ZuliaBase.Node node : NODE_SERVICE.getNodes()) {
			ZuliaConfig zuliaConfig = new ZuliaConfig();
			zuliaConfig.setServerAddress("localhost");
			zuliaConfig.setCluster(true);
			zuliaConfig.setClusterName(TEST_CLUSTER_NAME);
			zuliaConfig.setResponseCompression(true);
			//zuliaConfig.setRpcWorkers(44);

			String mongoServerUrl = getMongoServer();
			zuliaConfig.setMongoServers(Collections.singletonList(new MongoServer(mongoServerUrl, parseMongoPort(mongoServerUrl))));

			zuliaConfig.setDataPath(DATA_PATH + "/node" + i);
			zuliaConfig.setRestPort(node.getRestPort());
			zuliaConfig.setServicePort(node.getServicePort());

			if (configCustomizer != null) {
				configCustomizer.accept(zuliaConfig);
			}

			i++;

			ZuliaNode zuliaNode = new ZuliaNode(zuliaConfig, NODE_SERVICE);
			// listed before it starts, so a node that fails part way is still stopped and gives up its ports
			ZULIA_NODES.add(zuliaNode);
			zuliaNode.start(startRest);
		}
		waitForNodesToSeeEachOther();
		LOG.info("Started {} Nodes", ZULIA_NODES.size());

	}

	// A node routes only to the nodes it knows to be active, and it learns of one that started after it on its next
	// membership pass, up to a second later.
	private static void waitForNodesToSeeEachOther() throws Exception {
		Set<NodeKey> started = ZULIA_NODES.stream().map(zuliaNode -> NodeKey.of(ZuliaNode.nodeFromConfig(zuliaNode.getZuliaConfig())))
				.collect(Collectors.toSet());
		for (ZuliaNode zuliaNode : ZULIA_NODES) {
			String node = zuliaNode.getZuliaConfig().getServerAddress() + ":" + zuliaNode.getZuliaConfig().getServicePort();
			Await.until("node " + node + " to see the active nodes " + started, MEMBERSHIP_TIMEOUT, () -> activeNodes(zuliaNode).equals(started));
		}
	}

	// the node itself and the nodes it routes to
	private static Set<NodeKey> activeNodes(ZuliaNode zuliaNode) throws Exception {
		return zuliaNode.getIndexManager().getNodes(GetNodesRequest.newBuilder().setActiveOnly(true).build()).getNodeList().stream().map(NodeKey::of)
				.collect(Collectors.toSet());
	}

	/**
	 * Root directory the test nodes write their data under.
	 */
	public static String dataPath() {
		return DATA_PATH;
	}

	/**
	 * Service port of the node at the given index. Nodes take two consecutive ports each, service first.
	 */
	public static int servicePort(int nodeIndex) {
		return BASE_PORT + 1 + (nodeIndex * 2);
	}

	/**
	 * REST port of the node at the given index.
	 */
	public static int restPort(int nodeIndex) {
		return BASE_PORT + 2 + (nodeIndex * 2);
	}

	public static void createNodes(int nodeCount) {
		clearData();
		LOG.info("Creating {} Nodes", nodeCount);

		//drop nodes and index configs
		MongoProvider.getMongoClient().getDatabase(TEST_CLUSTER_NAME).drop();

		for (int i = 0; i < nodeCount; i++) {
			ZuliaBase.Node node = ZuliaBase.Node.newBuilder().setServerAddress("localhost").setServicePort(servicePort(i)).setRestPort(restPort(i)).build();
			NODE_SERVICE.addNode(node);
		}
	}

	public static void stopNodes() {

		LOG.info("Stopping {} Nodes", ZULIA_NODES.size());
		for (ZuliaNode zuliaNode : ZULIA_NODES) {
			zuliaNode.shutdown();
		}
		ZULIA_NODES.clear();

	}

	private static Integer parseMongoPort(String mongoInstanceUrl) {
		Matcher matcher = MONGO_URL_PATTERN.matcher(mongoInstanceUrl);

		if (matcher.find()) {

			return Integer.valueOf(matcher.group(3));

		}
		else {
			throw new IllegalArgumentException("A Mongo Instance URL was provided with an invalid format: " + mongoInstanceUrl);
		}
	}

}
