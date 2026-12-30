package tech.ytsaurus.spark.launcher

import org.slf4j.LoggerFactory
import tech.ytsaurus.spyt.args.Args
import tech.ytsaurus.spyt.wrapper.client.YtClientConfiguration



object HistoryServerLauncher extends App with VanillaLauncher with SparkLauncher {
  val log = LoggerFactory.getLogger(getClass)

  val launcherArgs = HistoryServerLauncherArgs(args)

  import launcherArgs._

  prepareProfiler()

  withYtClient(ytConfig) { yt =>
    withCypressDiscovery(baseDiscoveryPath, yt) { cypressDiscovery =>
      withService(startHistoryServer(logPath, memory)) { historyServer =>
        cypressDiscovery.registerSHS(historyServer.address)
        val historyWebUiUrl = s"${historyServer.webUiUrl.getScheme}://${historyServer.address}"
        publishWebUi(yt, "History Web UI", historyWebUiUrl)

        checkPeriodically(historyServer.isAlive(processCheckRetries))
        log.error("Shutdown SHS")
      }
    }
  }
}

case class HistoryServerLauncherArgs(logPath: String,
                                     memory: String,
                                     ytConfig: YtClientConfiguration,
                                     baseDiscoveryPath: String)

object HistoryServerLauncherArgs {
  def apply(args: Args): HistoryServerLauncherArgs = HistoryServerLauncherArgs(
    args.required("log-path"),
    args.optional("memory").getOrElse("1G"),
    YtClientConfiguration(args.optional),
    args.optional("base-discovery-path").getOrElse(sys.env("SPARK_BASE_DISCOVERY_PATH"))
  )

  def apply(args: Array[String]): HistoryServerLauncherArgs = HistoryServerLauncherArgs(Args(args))
}
