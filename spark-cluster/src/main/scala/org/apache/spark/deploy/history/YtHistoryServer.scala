package org.apache.spark.deploy.history

import org.apache.spark.deploy.history.HistoryServer.{createSecurityManager, initSecurity}
import tech.ytsaurus.spyt.logging.Logging
import org.apache.spark.internal.config.History
import org.apache.spark.ui.JettyUtils
import org.apache.spark.util.{ShutdownHookManager, Utils}
import org.apache.spark.{SecurityManager, SparkConf}
import tech.ytsaurus.spark.launcher.AddressUtils
import tech.ytsaurus.spyt.{HostAndPort, SparkAdapter, SparkVersionUtils}

class YtHistoryServer(conf: SparkConf,
                      provider: ApplicationHistoryProvider,
                      securityManager: SecurityManager,
                      port: Int) extends HistoryServer(conf, provider, securityManager, port) {

  override def initialize(): Unit = {
    val ytLogPageDelegate = new YtLogPageDelegateImpl(conf)
    attachPage(SparkAdapter.instance.createYtLogPage(ytLogPageDelegate))

    val servletParams: JettyUtils.ServletParams[String] =
      SparkAdapter.instance.createServletParams(ytLogPageDelegate).asInstanceOf[JettyUtils.ServletParams[String]]

    // This workaround via reflection is needed because jetty is shaded in Spark,
    // and we can't compile this class in SPYT using shaded classes
    val createServletHandlerMethod = JettyUtils.getClass.getDeclaredMethod("createServletHandler",
      classOf[String], classOf[JettyUtils.ServletParams[_]], classOf[SparkConf], classOf[String])
    val servletHandler = createServletHandlerMethod.invoke(JettyUtils, "/workerLog", servletParams, conf, "")

    // And this too
    val servletContextHandlerClass = if (SparkVersionUtils.lessThan("4.2.0")) {
      "org.sparkproject.jetty.servlet.ServletContextHandler"
    } else {
      "org.sparkproject.jetty.ee10.servlet.ServletContextHandler"
    }
    val attachHandlerMethod = this.getClass.getMethod("attachHandler", Class.forName(servletContextHandlerClass))
    attachHandlerMethod.invoke(this, servletHandler)

    super.initialize()
  }

}

object YtHistoryServer extends Logging {
  private val conf = new SparkConf

  def main(argStrings: Array[String]): Unit = {
    // almost exact copy of org.apache.spark.deploy.history.HistoryServer main method with slight changes
    Utils.initDaemon(log)
    new HistoryServerArguments(conf, argStrings)
    initSecurity()
    val securityManager = createSecurityManager(conf)

    val providerName = SparkAdapter.instance.getHistoryProviderName(conf)
    val provider = Utils.classForName[ApplicationHistoryProvider](providerName)
      .getConstructor(classOf[SparkConf])
      .newInstance(conf)

    val port = sys.env.get("YT_PORT_0") match {
      case Some(ytPort) => ytPort.toInt
      case None => conf.get(History.HISTORY_SERVER_UI_PORT)
    }

    val server = new YtHistoryServer(conf, provider, securityManager, port)
    server.bind()
    provider.start()
    val address = HostAndPort(server.publicHostName, server.boundPort)
    val webUiUrl = s"${server.scheme}$address"
    AddressUtils.writeAddressToFile("history", address.host, address.port, None, Some(webUiUrl), None)

    ShutdownHookManager.addShutdownHook { () => server.stop() }

    // Wait until the end of the world... or if the HistoryServer process is manually stopped
    while(true) { Thread.sleep(Int.MaxValue) }
  }
}
