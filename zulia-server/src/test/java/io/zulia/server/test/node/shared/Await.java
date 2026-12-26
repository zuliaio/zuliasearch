package io.zulia.server.test.node.shared;

import org.junit.jupiter.api.Assertions;

import java.time.Duration;

/** Polls for something a test waits on, and says what it was when the wait runs out. */
public final class Await {

	/** What a test waits for. */
	@FunctionalInterface
	public interface Condition {
		boolean holds() throws Exception;
	}

	private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);
	private static final long POLL_MILLIS = 5;

	private Await() {
	}

	/** Waits up to ten seconds for the condition and fails the test with a message that names what it waited for after that. */
	public static void until(String what, Condition condition) throws Exception {
		until(what, DEFAULT_TIMEOUT, condition);
	}

	public static void until(String what, Duration timeout, Condition condition) throws Exception {
		if (!holdsWithin(timeout, condition)) {
			Assertions.fail("Timed out after " + timeout.toSeconds() + "s waiting for " + what);
		}
	}

	/** Waits up to the timeout for the condition. False when it never held, for a test that asserts on a value afterwards. */
	public static boolean holdsWithin(Duration timeout, Condition condition) throws Exception {
		long deadline = System.nanoTime() + timeout.toNanos();
		while (!condition.holds()) {
			if (System.nanoTime() > deadline) {
				return false;
			}
			Thread.sleep(POLL_MILLIS);
		}
		return true;
	}
}
