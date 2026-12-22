package org.apache.spark.sql.connect.ytsaurus

import org.sparkproject.connect.grpc.{ForwardingServerCallListener, Metadata, ServerCall, ServerCallHandler,
  ServerInterceptor, Status}

import java.util.concurrent.TimeUnit

/**
 * Tracks in-flight gRPC requests so they keep the Spark Connect server alive.
 *
 * Spark loads the interceptor through its no-argument constructor, which shares request activity with
 * [[SpytConnectServer]]. The server calls `tryStopIfIdle` to commit to shutdown after requests and Spark
 * executions have both been idle for the configured timeout. Later requests receive `UNAVAILABLE`.
 */
class SpytConnectIdleInterceptor private[ytsaurus] (activity: SpytConnectIdleInterceptor.RequestActivity)
  extends ServerInterceptor {

  def this() = this(SpytConnectIdleInterceptor.activity)

  override def interceptCall[ReqT, RespT](
    call: ServerCall[ReqT, RespT],
    headers: Metadata,
    next: ServerCallHandler[ReqT, RespT]): ServerCall.Listener[ReqT] = {
    if (activity.tryStartRequest()) {
      val listener = try {
        next.startCall(call, headers)
      } catch {
        case error: Throwable =>
          activity.finishRequest()
          throw error
      }
      new ForwardingServerCallListener.SimpleForwardingServerCallListener[ReqT](listener) {
        override def onComplete(): Unit = {
          try {
            super.onComplete()
          } finally {
            activity.finishRequest()
          }
        }

        override def onCancel(): Unit = {
          try {
            super.onCancel()
          } finally {
            activity.finishRequest()
          }
        }
      }
    } else {
      call.close(Status.UNAVAILABLE.withDescription("Spark Connect server is shutting down"), new Metadata())
      new ServerCall.Listener[ReqT]() {}
    }
  }
}

object SpytConnectIdleInterceptor {

  private[ytsaurus] val activity = new RequestActivity(System.nanoTime _)

  private[ytsaurus] final class RequestActivity(nanoTime: () => Long) {

    private var activeRequests = 0
    private var lastRequestFinishTime = nanoTime()
    private var isStopping = false

    def tryStartRequest(): Boolean = synchronized {
      if (isStopping) {
        false
      } else {
        activeRequests += 1
        true
      }
    }

    def finishRequest(): Unit = synchronized {
      lastRequestFinishTime = nanoTime()
      activeRequests -= 1
    }

    def tryStopIfIdle(timeoutMillis: Long)(executionsAreIdle: => Boolean): Boolean = synchronized {
      // Commit to shutdown under the same lock used to admit requests.
      if (!isStopping) {
        // The first execution check initializes Spark's idle clock.
        isStopping = executionsAreIdle && activeRequests == 0 &&
          nanoTime() - lastRequestFinishTime > TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
      }
      isStopping
    }
  }
}
