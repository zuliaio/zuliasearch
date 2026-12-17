package io.zulia.server.connection.server.handler;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;
import io.zulia.cache.MetaKeys;
import io.zulia.server.exceptions.ShardOfflineException;
import io.zulia.server.index.ZuliaIndexManager;

public abstract class ServerRequestHandler<S, Q> {

	// gRPC clients reject trailers over 8 KiB by default, which turns the error into a transport failure with no message
	private static final int MAX_ERROR_LENGTH = 4096;

	private final ZuliaIndexManager indexManager;

	public ServerRequestHandler(ZuliaIndexManager indexManager) {
		this.indexManager = indexManager;
	}

	public void handleRequest(Q request, StreamObserver<S> responseObserver) {
		try {
			S s = handleCall(indexManager, request);
			responseObserver.onNext(s);
			responseObserver.onCompleted();
		}
		catch (Throwable e) {
			responseObserver.onError(toStatusException(e));
			onError(e);
		}
	}

	/**
	 * Wraps an error so the client receives its message, which gRPC otherwise drops.
	 */
	static StatusException toStatusException(Throwable e) {
		Metadata metadata = new Metadata();
		String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
		metadata.put(MetaKeys.ERROR_KEY, truncate(message));
		Status status = Status.UNKNOWN;
		if (e instanceof IllegalArgumentException) {
			status = Status.INVALID_ARGUMENT;
		}
		if (e instanceof ShardOfflineException) {
			status = Status.UNAVAILABLE;
		}
		return new StatusException(status, metadata);
	}

	private static String truncate(String message) {
		if (message.length() <= MAX_ERROR_LENGTH) {
			return message;
		}
		return message.substring(0, MAX_ERROR_LENGTH) + "... (truncated from " + message.length() + " characters)";
	}

	protected abstract S handleCall(ZuliaIndexManager indexManager, Q request) throws Exception;

	protected abstract void onError(Throwable e);

}
