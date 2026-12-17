package org.apache.spark.sql.connect.ytsaurus

import org.apache.spark.connect.proto.{AnalyzePlanRequest, AnalyzePlanResponse, SparkConnectServiceGrpc}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.sparkproject.connect.grpc.{Metadata, MethodDescriptor, ServerCall, ServerCallHandler, Status}

import java.util.concurrent.TimeUnit

class SpytConnectIdleInterceptorTest extends AnyFlatSpec with Matchers {

  private val serverCall = new ServerCall[AnalyzePlanRequest, AnalyzePlanResponse] {
    override def getMethodDescriptor: MethodDescriptor[AnalyzePlanRequest, AnalyzePlanResponse] =
      SparkConnectServiceGrpc.getAnalyzePlanMethod

    override def request(numMessages: Int): Unit = ()

    override def sendHeaders(headers: Metadata): Unit = ()

    override def sendMessage(message: AnalyzePlanResponse): Unit = ()

    override def close(status: Status, trailers: Metadata): Unit = fail(s"Request closed unexpectedly with $status")

    override def isCancelled: Boolean = false
  }

  private val terminalCallbacks: Seq[(String, ServerCall.Listener[AnalyzePlanRequest] => Unit)] = Seq(
    ("onComplete", _.onComplete()),
    ("onCancel", _.onCancel()))

  behavior of "SpytConnectIdleInterceptor.interceptCall"

  terminalCallbacks.foreach { case (callbackName, completeRequest) =>
    it should s"release the request after $callbackName" in {
      val timeoutMillis = 1000L
      val timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
      var now = 0L
      val activity = new SpytConnectIdleInterceptor.RequestActivity(() => now)
      val interceptor = new SpytConnectIdleInterceptor(activity)
      val next: ServerCallHandler[AnalyzePlanRequest, AnalyzePlanResponse] =
        (_, _) => new ServerCall.Listener[AnalyzePlanRequest]() {}
      val listener = interceptor.interceptCall(serverCall, new Metadata(), next)

      now += timeoutNanos + 1
      activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe false
      completeRequest(listener)
      now += timeoutNanos
      activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe false
      now += 1
      activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe true
    }
  }

  it should "release the request and propagate the original error when startCall throws" in {
    val timeoutMillis = 1000L
    val timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    var now = 0L
    val activity = new SpytConnectIdleInterceptor.RequestActivity(() => now)
    val interceptor = new SpytConnectIdleInterceptor(activity)
    val failure = new IllegalStateException("Failed to start the request")
    val next: ServerCallHandler[AnalyzePlanRequest, AnalyzePlanResponse] = (_, _) => throw failure

    now += timeoutNanos + 1
    val thrown = intercept[IllegalStateException] {
      interceptor.interceptCall(serverCall, new Metadata(), next)
    }
    thrown should be theSameInstanceAs failure
    activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe false
    now += timeoutNanos + 1
    activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe true
  }

  behavior of "Spark Connect idle timeout"

  it should "wait for overlapping requests and start the idle timeout when the last one finishes" in {
    val timeoutMillis = 1000L
    val timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis)
    var now = 0L
    val activity = new SpytConnectIdleInterceptor.RequestActivity(() => now)

    activity.tryStartRequest() shouldBe true
    activity.tryStartRequest() shouldBe true
    now += timeoutNanos + 1
    activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe false

    activity.finishRequest()
    now += timeoutNanos + 1
    activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe false

    activity.finishRequest()
    now += timeoutNanos
    activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe false
    now += 1
    activity.tryStopIfIdle(timeoutMillis)(executionsAreIdle = true) shouldBe true
    activity.tryStartRequest() shouldBe false
  }

  it should "check Spark executions from the first poll and wait for them to finish" in {
    var now = 0L
    val activity = new SpytConnectIdleInterceptor.RequestActivity(() => now)
    var executionChecks = 0
    val shouldStop = activity.tryStopIfIdle(1000L) {
      executionChecks += 1
      true
    }
    shouldStop shouldBe false
    executionChecks shouldBe 1

    now = TimeUnit.SECONDS.toNanos(2)
    activity.tryStopIfIdle(1000L)(executionsAreIdle = false) shouldBe false
    activity.tryStopIfIdle(1000L)(executionsAreIdle = true) shouldBe true
  }
}
