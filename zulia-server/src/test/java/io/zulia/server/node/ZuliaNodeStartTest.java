package io.zulia.server.node;

import io.zulia.server.cmd.ZuliaD;
import io.zulia.server.config.ZuliaConfig;
import io.zulia.server.config.single.SingleNodeService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

public class ZuliaNodeStartTest {

	private static int freePort() throws IOException {
		try (ServerSocket socket = new ServerSocket(0)) {
			return socket.getLocalPort();
		}
	}

	private static void awaitLine(Process node, Path output, String line) throws Exception {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
		while (!Files.readString(output).contains(line)) {
			if (!node.isAlive()) {
				Assertions.fail("The node exited with <" + node.exitValue() + "> before it logged <" + line + ">\n" + Files.readString(output));
			}
			if (System.nanoTime() > deadline) {
				Assertions.fail("The node did not log <" + line + "> within 60 seconds\n" + Files.readString(output));
			}
			Thread.sleep(100);
		}
	}

	/**
	 * Starts a node in a JVM of its own, since only a stop signal runs Micronaut's shutdown hook next to the node's.
	 * Sends the signal once the node has logged the given line and returns all that the node logged.
	 */
	private static String logOfNodeStoppedAfter(String line, int servicePort, Path tempDir) throws Exception {
		Path config = Files.writeString(tempDir.resolve("zulia.yaml"), """
				cluster: false
				dataPath: %s
				serverAddress: localhost
				servicePort: %d
				restPort: %d
				""".formatted(Files.createDirectories(tempDir.resolve("data")), servicePort, freePort()));
		Path output = tempDir.resolve("node.log");

		String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
		Process node = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), ZuliaD.class.getName(), "start", "--config",
				config.toString()).redirectErrorStream(true).redirectOutput(output.toFile()).start();
		try {
			Assumptions.assumeTrue(node.supportsNormalTermination(), "This platform can only kill a process, which runs no shutdown hook");
			awaitLine(node, output, line);
			node.destroy();
			Assertions.assertTrue(node.waitFor(60, TimeUnit.SECONDS), "The node was still running 60 seconds after the stop signal");
		}
		finally {
			node.destroyForcibly();
		}
		return Files.readString(output);
	}

	@Test
	public void aStopSignalStopsTheNodeWithNoException(@TempDir Path tempDir) throws Exception {
		int servicePort = freePort();
		String log = logOfNodeStoppedAfter(":" + servicePort + " started", servicePort, tempDir);
		Assertions.assertTrue(log.contains(":" + servicePort + " stopped"), "The node did not report that it stopped\n" + log);
		Assertions.assertFalse(log.contains("Exception"), "The node reported an exception while it stopped on a signal\n" + log);
	}

	@Test
	public void aStopSignalDuringStartStillStopsTheNode(@TempDir Path tempDir) throws Exception {
		int servicePort = freePort();
		// the REST server needs most of a second more to start, so this signal arrives part way through the start
		String log = logOfNodeStoppedAfter(":" + servicePort + " starting", servicePort, tempDir);
		Assertions.assertTrue(log.contains(":" + servicePort + " stopped"), "The node got a stop signal while it started and did not report that it stopped\n" + log);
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
