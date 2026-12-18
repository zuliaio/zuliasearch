package io.zulia.server.config;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The config files in the release archive must load and keep their mode. zuliad reads zulia.yaml when --config is not given, so that file has to start a
 * single node from a fresh unpack with no MongoDB and no edits.
 */
public class ShippedConfigTest {

	private static final Path DIST_DIR = Path.of(System.getProperty("zulia.test.distPath"));

	private static ZuliaConfig load(String fileName) throws IOException {
		try (Reader reader = Files.newBufferedReader(DIST_DIR.resolve("config").resolve(fileName))) {
			return new Yaml(new Constructor(ZuliaConfig.class, new LoaderOptions())).load(reader);
		}
	}

	@Test
	public void defaultConfigIsSingleNode() throws IOException {
		ZuliaConfig zuliaConfig = load("zulia.yaml");

		Assertions.assertFalse(zuliaConfig.isCluster(), "config/zulia.yaml is the default config and must not join a cluster");

		Path dataPath = Path.of(zuliaConfig.getDataPath());
		Assertions.assertFalse(dataPath.isAbsolute(), "config/zulia.yaml dataPath <" + dataPath + "> must be relative to the install directory");
		Assertions.assertTrue(Files.isDirectory(DIST_DIR.resolve(dataPath)),
				"config/zulia.yaml dataPath <" + dataPath + "> must be a folder that ships in the archive, since zuliad refuses to start without it");
	}

	@Test
	public void clusterConfigIsClusterMode() throws IOException {
		ZuliaConfig zuliaConfig = load("zulia-cluster.yaml");

		Assertions.assertTrue(zuliaConfig.isCluster(), "config/zulia-cluster.yaml must start in cluster mode");
		Assertions.assertFalse(zuliaConfig.getMongoServers().isEmpty(), "config/zulia-cluster.yaml must list a MongoDB server");
	}
}
