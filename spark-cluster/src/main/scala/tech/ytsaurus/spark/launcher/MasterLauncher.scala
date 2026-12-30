package tech.ytsaurus.spark.launcher

import com.codahale.metrics.MetricRegistry
import org.slf4j.LoggerFactory
import tech.ytsaurus.spark.launcher.AdditionalMetricsSender.startAdditionalMetricsSenderIfDefined
import tech.ytsaurus.spark.metrics.AdditionalMetrics
import tech.ytsaurus.spyt.args.Args
import tech.ytsaurus.spyt.wrapper.client.YtClientConfiguration
import tech.ytsaurus.spyt.wrapper.discovery.SparkConfYsonable

import java.time.Duration

object MasterLauncher extends App
  with VanillaLauncher
  with SparkLauncher {

  private val log = LoggerFactory.getLogger(getClass)
  private val instance = "master"

  val masterArgs = MasterLauncherArgs(args)

  import masterArgs._

  val autoscalerConf: Option[AutoScaler.Conf] = AutoScaler.Conf(sparkSystemProperties)
  val additionalMetrics: MetricRegistry = new MetricRegistry
  AdditionalMetrics.register(additionalMetrics, instance)

  withYtClient(ytConfig) { yt =>
    val masterGroupId = groupId.map(getFullGroupId)
    withCompoundDiscovery(masterGroupId, masterGroupId, Some(baseDiscoveryPath), Some(yt)) { discoveryService =>
      log.info("Used discovery service: " + discoveryService.toString)
      withService(startMaster()) { master =>
        master.waitAndThrowIfNotAlive(Duration.ofMinutes(5))

        val masterAddress = master.masterAddress
        log.info("Register master")
        discoveryService.registerMaster(
          operationId,
          masterAddress,
          clusterVersion,
          SparkConfYsonable(sparkSystemProperties)
        )
        log.info("Master registered")

        publishWebUi(yt, "Master Web UI", masterAddress.webUiUri.toString)

        autoscalerConf foreach { conf =>
          AutoScaler.start(AutoScaler.build(conf, discoveryService, yt), conf, additionalMetrics)
        }

        startAdditionalMetricsSenderIfDefined(sparkSystemProperties, spytHome, instance, additionalMetrics)

        def isAlive: Boolean = {
          val isMasterAlive = master.isAlive(processCheckRetries)

          val res = isMasterAlive
          if (res) {
            discoveryService.updateMaster(
              operationId,
              masterAddress,
              clusterVersion,
              SparkConfYsonable(sparkSystemProperties)
            )
          }
          res
        }

        checkPeriodically(isAlive)
        log.error("Master is not alive")
      }
    }
  }
}

case class MasterLauncherArgs(ytConfig: YtClientConfiguration,
                              baseDiscoveryPath: String,
                              operationId: String,
                              groupId: Option[String])

object MasterLauncherArgs {
  def apply(args: Args): MasterLauncherArgs = MasterLauncherArgs(
    YtClientConfiguration(args.optional),
    args.optional("base-discovery-path").getOrElse(sys.env("SPARK_BASE_DISCOVERY_PATH")),
    args.optional("operation-id").getOrElse(sys.env("YT_OPERATION_ID")),
    args.optional("discovery-group-id").orElse(sys.env.get("SPARK_DISCOVERY_GROUP_ID")),
  )

  def apply(args: Array[String]): MasterLauncherArgs = MasterLauncherArgs(Args(args))
}
