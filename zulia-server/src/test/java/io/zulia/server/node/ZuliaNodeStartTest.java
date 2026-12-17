package io.zulia.server.node;

import io.zulia.server.config.ZuliaConfig;
import io.zulia.server.config.single.SingleNodeService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;

public class ZuliaNodeStartTest {

	private static int freePort() throws IOException {
		try (ServerSocket socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	@Test
	public void aStoppedNodeHasGivenUpItsRestPort(@TempDir Path tempDir) throws Exception {
		ZuliaConfig zuliaConfig = new ZuliaConfig();
		zuliaConfig.setServerAddress("localhost");
		zuliaConfig.setCluster(false);
		zuliaConfig.setDataPath(Files.createDirectories(tempDir.resolve("data")).toString());
		zuliaConfig.setServicePort(freePort());
		zuliaConfig.setRestPort(freePort());

		// more than once, since the port is not given up late every time
		for (int i = 0; i < 5; i++) {
			ZuliaNode node = new ZuliaNode(zuliaConfig, new SingleNodeService(zuliaConfig));
			try {
				node.start();
			}
			finally {
				node.shutdown();
			}
			try (ServerSocket restPort = new ServerSocket()) {
				restPort.bind(new InetSocketAddress("localhost", zuliaConfig.getRestPort()));
			}
			catch (BindException e) {
				Assertions.fail("The node has stopped and still holds its REST port <" + zuliaConfig.getRestPort() + ">, so a node started on it now fails", e);
			}
		}
	}
}
