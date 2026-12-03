package tech.ytsaurus.spyt.wrapper.client

import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.unix.DomainSocketAddress
import org.slf4j.LoggerFactory
import tech.ytsaurus.client.{DirectYTsaurusClient, DiscoveryClient, RetryPolicy, YTsaurusClient, YTsaurusClientConfig, YTsaurusCluster}
import tech.ytsaurus.client.bus.DefaultBusConnector
import tech.ytsaurus.client.discovery.StaticDiscoverer
import tech.ytsaurus.client.rpc.RpcOptions
import tech.ytsaurus.core.common.YTsaurusErrorCode
import tech.ytsaurus.spyt.utils.NettyUtils

import java.net.{InetSocketAddress, SocketAddress}
import java.time.Duration
import java.util.concurrent.ThreadFactory
import java.util.{ArrayList => JArrayList}

trait YtClientUtils {
  private val log = LoggerFactory.getLogger(getClass)

  private val daemonThreadFactory = new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val thread = new Thread(r)
      thread.setDaemon(true)
      thread
    }
  }

  private def createFixedProxyRpcClient(
    config: YtClientConfiguration,
    address: String,
    nThreads: Int): YtRpcClient = {
    log.info(s"Create fixed-proxy RPC YT Client to $address, retries: ${config.retry}")
    val socketAddress = parseHostPort(address)
    val group = new NioEventLoopGroup(nThreads, daemonThreadFactory)
    val connector = new DefaultBusConnector(group, true)
      .setReadTimeout(config.timeout)
      .setWriteTimeout(config.timeout)

    try {
      config.httpConnectProxy.foreach(proxy => connector.setHttpConnectProxy(proxy.toAddress))
      val rpcOptions = new RpcOptions()
      rpcOptions.setTimeouts(config.timeout)
      rpcOptions.setRetries(config.retry)
      val clientConfig = YTsaurusClientConfig.builder().setRpcOptions(rpcOptions)
      val yt = DirectYTsaurusClient.builder()
        .setSharedBusConnector(connector)
        .setAddress(socketAddress)
        .setAuth(config.clientAuth(clientConfig))
        .setConfig(clientConfig.build())
        .setRetryRequests(config.retry.enabled)
        .build()
      YtRpcClient(s"${config.normalizedProxy}@$address", yt, connector)
    } catch {
      case e: Throwable =>
        connector.close()
        throw e
    }
  }

  private def createDynamicProxiesRpcClient(
    config: YtClientConfiguration,
    nThreads: Int,
    rpcClientListener: Option[SpytRpcClientListener]): YtRpcClient = {
    log.info(s"Create RPC YT Client for proxy ${config.proxy}")
    val maybeJobProxy = jobProxyEndpoint(config)
    val connector =
      NettyUtils.createBusConnector(nThreads, maybeJobProxy.isDefined, config.timeout, daemonThreadFactory)

    try {
      val rpcOptions = new RpcOptions()
      rpcOptions.setTimeouts(config.timeout)
      if (rpcClientListener.isDefined) {
        rpcOptions.setRpcClientListener(rpcClientListener.get)
      }

      val yt = maybeJobProxy match {
        case Some(jobProxy) => createJobProxyClient(config, connector, rpcOptions, jobProxy)
        case None => createRemoteProxiesClient(connector, rpcOptions, config)
      }
      log.info(s"YtClient for proxy ${config.proxy} created")
      YtRpcClient(config.proxy, yt, connector)
    } catch {
      case e: Throwable =>
        connector.close()
        throw e
    }
  }

  private def parseHostPort(address: String): SocketAddress = {
    val idx = address.lastIndexOf(':')
    require(idx > 0 && idx < address.length - 1, s"Address must be in 'host:port' form, got '$address'")
    val host = address.substring(0, idx)
    val port = address.substring(idx + 1).toInt
    new InetSocketAddress(host, port)
  }

  def createRpcClient(
    config: YtClientConfiguration,
    nThreads: Int,
    rpcClientListener: Option[SpytRpcClientListener] = None): YtRpcClient = {
    config.fixedProxyAddress match {
      case Some(address) => createFixedProxyRpcClient(config, address, nThreads)
      case None => createDynamicProxiesRpcClient(config, nThreads, rpcClientListener)
    }
  }

  private def jobProxyEndpoint(config: YtClientConfiguration): Option[SocketAddress] = {
    if (!config.useCommonProxies && sys.env.get("SPARK_YT_RPC_JOB_PROXY_ENABLED").exists(_.toBoolean)) {
      for {
        socketFile <- sys.env.get("YT_JOB_PROXY_SOCKET_PATH")
      } yield new DomainSocketAddress(socketFile)
    } else {
      log.info(s"RPC Job proxy disabled (proxy: ${config.proxy})")
      None
    }
  }

  private def buildYTsaurusClient(connector: DefaultBusConnector, cluster: YTsaurusCluster,
                                  config: YtClientConfiguration, rpcOptions: RpcOptions): YTsaurusClient = {
    val clientBuilder = YTsaurusClient.builder()
    val clientConfig = YTsaurusClientConfig.builder().setRpcOptions(rpcOptions).setUseTLS(config.isHttps)

    clientBuilder.setSharedBusConnector(connector)
      .setClusters(java.util.List.of[YTsaurusCluster](cluster))
      .setAuth(config.clientAuth(clientConfig))
      .setConfig(clientConfig.build())

    config.httpConnectProxy.foreach { proxy =>
      connector.setHttpConnectProxy(proxy.toAddress)
      clientBuilder.setHttpConnectProxy(proxy.host, proxy.port)
    }

    config.proxyNetworkName.foreach(clientBuilder.setProxyNetworkName(_))
    config.proxyRole.foreach(clientBuilder.setProxyRole(_))

    clientBuilder.build()
  }

  private def createJobProxyClient(config: YtClientConfiguration,
                                   connector: DefaultBusConnector,
                                   rpcOptions: RpcOptions,
                                   address: SocketAddress): DirectYTsaurusClient = {
    rpcOptions.setRetries(config.retry)
    val clientConfig = YTsaurusClientConfig.builder().setRpcOptions(rpcOptions)
    DirectYTsaurusClient.builder()
      .setSharedBusConnector(connector)
      .setAddress(address)
      .setAuth(config.clientAuth(clientConfig))
      .setConfig(clientConfig.build())
      .setRetryRequests(config.retry.enabled)
      .build()
  }

  private def createRemoteProxiesClient(connector: DefaultBusConnector,
                                        rpcOptions: RpcOptions,
                                        config: YtClientConfiguration): YTsaurusClient = {
    val cluster = new YTsaurusCluster(
      config.fullProxy,
      config.fullProxy,
      config.port,
      new JArrayList(),
      config.proxyRole.orNull)

    val client = buildYTsaurusClient(connector, cluster, config, rpcOptions)

    initYtClient(client)
  }

  private def initYtClient(client: YTsaurusClient): YTsaurusClient = {
    try {
      client.waitProxies.join
      client
    } catch {
      case e: Throwable =>
        client.close()
        throw e
    }
  }

  def createDiscoveryClient(): DiscoveryClient = {
    val connector = new DefaultBusConnector(new NioEventLoopGroup(1, daemonThreadFactory), true)
      .setReadTimeout(Duration.ofMinutes(1))
      .setWriteTimeout(Duration.ofMinutes(1))

    try {
      val rpcOptions = new RpcOptions()
      rpcOptions.setTimeouts(Duration.ofMinutes(1))
      val discoverer = StaticDiscoverer.loadFromEnvironment()
      val discoveryClient = DiscoveryClient.builder()
        .setDiscoverer(discoverer)
        .setOwnBusConnector(connector)
        .setRpcOptions(rpcOptions)
        .build();
      discoveryClient
    } catch {
      case e: Throwable =>
        connector.close()
        throw e
    }
  }

  implicit class RichRpcOptions(options: RpcOptions) {
    def setTimeouts(timeout: Duration): RpcOptions = {
      options.setGlobalTimeout(timeout)
      options.setStreamingReadTimeout(timeout)
      options.setStreamingWriteTimeout(timeout)
    }

    def setRetries(retry: YtClientRetryConfiguration): RpcOptions = {
      if (retry.enabled) {
        val codes = retry.additionalErrorCodes ++ Set(
          YTsaurusErrorCode.RequestQueueSizeLimitExceeded.getCode,
          YTsaurusErrorCode.RpcRequestQueueSizeLimitExceeded.getCode,
          YTsaurusErrorCode.TooManyRequests.getCode)
        options.setRetryPolicyFactory(() => RetryPolicy.attemptLimited(retry.attemptLimit,
          RetryPolicy.forCodes((code: Integer) => codes.contains(code))))
        options.setMinBackoffTime(retry.initialBackoff)
        options.setMaxBackoffTime(retry.maxBackoff)
      }
      options
    }
  }

}
