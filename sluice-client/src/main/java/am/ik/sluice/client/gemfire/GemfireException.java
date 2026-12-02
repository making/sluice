package am.ik.sluice.client.gemfire;

/**
 * Why a call to the cluster failed: every server tried, and why each failed.
 */
public final class GemfireException extends Exception {

	public GemfireException(String message) {
		super(message);
	}

	public GemfireException(String message, Throwable cause) {
		super(message, cause);
	}

}
