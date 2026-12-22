
package org.apache.spark.deploy.ytsaurus

import org.apache.spark.internal.config.ConfigBuilder
import tech.ytsaurus.spyt.BuildInfo
import tech.ytsaurus.spyt.wrapper.config.Utils.releaseTypeDirectory

import java.util.concurrent.TimeUnit

object Config {
  val GLOBAL_CONFIG_PATH = ConfigBuilder("spark.ytsaurus.config.global.path")
    .doc("Path to global Spark configuration for the whole YTsaurus cluster")
    .version("1.76.0")
    .stringConf
    .createWithDefault("//home/spark/conf/global")

  val RELEASE_CONFIG_PATH = ConfigBuilder("spark.ytsaurus.config.releases.path")
    .doc("Root path for SPYT releases configuration")
    .version("1.76.0")
    .stringConf
    .createWithDefault(s"//home/spark/conf/${releaseTypeDirectory(BuildInfo.version)}")

  val SPARK_DISTRIBUTIVES_PATH = ConfigBuilder("spark.ytsaurus.distributives.path")
    .doc("Root path for Spark distributives")
    .version("2.0.0")
    .stringConf
    .createWithDefault("//home/spark/distrib")

  val LAUNCH_CONF_FILE = ConfigBuilder("spark.ytsaurus.config.launch.file")
    .doc("SPYT release configuration file name")
    .version("1.76.0")
    .stringConf
    .createWithDefault("spark-launch-conf")

  val SPYT_VERSION = ConfigBuilder("spark.ytsaurus.spyt.version")
    .doc("SPYT version to use on cluster")
    .version("1.76.0")
    .stringConf
    .createOptional

  val YTSAURUS_MAX_DRIVER_FAILURES = ConfigBuilder("spark.ytsaurus.driver.maxFailures")
    .doc("Maximum driver task failures before operation failure")
    .version("1.76.0")
    .intConf
    .createWithDefault(5)

  // From Spark 3.5.0 there also exists an option spark.executor.maxNumFailures which also resolves to constant
  // MAX_EXECUTOR_FAILURES
  val YTSAURUS_MAX_EXECUTOR_FAILURES = ConfigBuilder("spark.ytsaurus.executor.maxFailures")
    .doc("Maximum executor task failures before operation failure")
    .version("1.76.0")
    .intConf
    .createWithDefault(10)

  val EXECUTOR_OPERATION_START_MAX_RETRIES = ConfigBuilder("spark.ytsaurus.executor.operation.start.maxRetries")
    .doc("Maximum retries after the initial executor operation startup attempt. " +
      "Retries use exponential backoff from 5 seconds up to 60 seconds; zero disables retries.")
    .version("2.12.0")
    .intConf
    .checkValue(_ >= 0, "The executor operation startup retry count must be non-negative.")
    .createWithDefault(5)

  val EXECUTOR_OPERATION_SHUTDOWN_DELAY = ConfigBuilder("spark.ytsaurus.executor.operation.shutdown.delay")
    .doc("Time for executors to shutdown themselves before terminating the executor operation, milliseconds")
    .version("1.76.0")
    .longConf
    .createWithDefault(10000)

  val YTSAURUS_EXECUTOR_APP_ID_CHECK_ENABLED = ConfigBuilder("spark.ytsaurus.executor.appIdCheck.enabled")
    .doc("Reject executors that try to register with the driver but were launched for another application, " +
      "e.g. executors of a previous driver operation restarted by YTsaurus on the same host")
    .version("2.12.0")
    .booleanConf
    .createWithDefault(true)

  val EXECUTOR_STATE_POLL_INTERVAL = ConfigBuilder("spark.ytsaurus.executor.state.poll.interval")
    .doc("Interval between executor operation state checks in milliseconds")
    .version("2.8.0")
    .timeConf(TimeUnit.MILLISECONDS)
    .createWithDefault(20000L)

  val YTSAURUS_POOL = ConfigBuilder("spark.ytsaurus.pool")
    .doc("YTsaurus scheduler pool to execute this job")
    .version("1.78.0")
    .stringConf
    .createOptional

  val YTSAURUS_IS_PYTHON = ConfigBuilder("spark.ytsaurus.isPython")
    .internal()
    .version("1.78.0")
    .booleanConf
    .createWithDefault(false)

  val YTSAURUS_IS_PYTHON_BINARY = ConfigBuilder("spark.ytsaurus.isPythonBinary")
    .internal()
    .version("2.4.0")
    .booleanConf
    .createWithDefault(false)

  val YTSAURUS_PYTHON_BINARY_ENTRY_POINT = ConfigBuilder("spark.ytsaurus.python.binary.entry.point")
    .doc("An entry point for python binary for cluster mode if it's not main method. It is taken from " +
      "Y_PYTHON_ENTRY_POINT environment variable if not explicitly specified as spark-submit --conf parameter. " +
      "For client mode Y_PYTHON_ENTRY_POINT environment variable should be used.")
    .version("2.4.0")
    .stringConf
    .createOptional

  val YTSAURUS_PYTHON_BINARY_FILE = ConfigBuilder("spark.ytsaurus.python.binary.file")
    .doc("The name of python binary file. If not specified then the value of spark.ytsaurus.primary.resource is used")
    .version("2.11.1")
    .stringConf
    .createOptional

  val YTSAURUS_PYTHON_EXECUTABLE = ConfigBuilder("spark.ytsaurus.python.executable")
    .internal()
    .version("1.78.0")
    .stringConf
    .createOptional

  val TCP_PROXY_ENABLED = ConfigBuilder("spark.ytsaurus.tcp.proxy.enabled")
    .version("2.1.0")
    .booleanConf
    .createWithDefault(false)

  val TCP_PROXY_RANGE_START = ConfigBuilder("spark.ytsaurus.tcp.proxy.range.start")
    .version("2.1.0")
    .intConf
    .createWithDefault(30000)

  val TCP_PROXY_RANGE_SIZE = ConfigBuilder("spark.ytsaurus.tcp.proxy.range.size")
    .version("2.1.0")
    .intConf
    .createWithDefault(1000)

  val YTSAURUS_CUDA_VERSION = ConfigBuilder("spark.ytsaurus.cuda.version")
    .version("2.1.0")
    .stringConf
    .createOptional

  val DRIVER_OPERATION_ID = "spark.ytsaurus.driver.operation.id"
  val TASK_PROXY_BASE_DOMAIN = "spark.ytsaurus.driver.taskProxy.baseDomain"
  val SUBMISSION_ID = "spark.ytsaurus.submission.id"
  val EXECUTOR_OPERATION_ID = "spark.ytsaurus.executor.operation.id"
  val SPARK_PRIMARY_RESOURCE = "spark.ytsaurus.primary.resource"

  val YTSAURUS_REDIRECT_STDOUT_TO_STDERR = ConfigBuilder("spark.ytsaurus.redirect.stdout.to.stderr")
    .version("2.1.0")
    .booleanConf
    .createWithDefault(false)

  val YTSAURUS_DOCKER_IMAGE = ConfigBuilder("spark.ytsaurus.docker.image")
    .doc("Docker image for the YTsaurus driver and executor tasks")
    .version("2.12.0")
    .stringConf
    .createOptional

  val YTSAURUS_PORTO_LAYER_PATHS = ConfigBuilder("spark.ytsaurus.porto.layer.paths")
    .version("2.1.0")
    .stringConf
    .createOptional

  val YTSAURUS_EXTRA_PORTO_LAYER_PATHS = ConfigBuilder("spark.ytsaurus.porto.extra.layer.paths")
    .version("2.1.0")
    .stringConf
    .createOptional

  val YTSAURUS_DRIVER_OPERATION_DUMP_PATH = ConfigBuilder("spark.ytsaurus.driver.operation.dump.path")
    .doc("File where driver operation id will be written after successful start")
    .version("2.2.0")
    .stringConf
    .createOptional

  val YTSAURUS_REMOTE_TEMP_FILES_DIRECTORY = ConfigBuilder("spark.ytsaurus.remote.temp.files.directory")
    .doc("Path to temporary directory on Cypress for uploading local files and file cache")
    .version("2.4.0")
    .stringConf
    .createWithDefault("//tmp/yt_wrapper/file_storage")

  val SPYT_ANNOTATIONS = "spark.ytsaurus.annotations"
  val SPYT_DRIVER_ANNOTATIONS = "spark.ytsaurus.driver.annotations"
  val SPYT_EXECUTORS_ANNOTATIONS = "spark.ytsaurus.executors.annotations"

  val YTSAURUS_DRIVER_WATCH = ConfigBuilder("spark.ytsaurus.driver.watch")
    .doc("Enable logging for driver operation")
    .version("2.4.2")
    .booleanConf
    .createWithDefault(true)

  val YTSAURUS_NETWORK_PROJECT = ConfigBuilder("spark.ytsaurus.network.project")
    .doc("Network project name")
    .version("2.4.3")
    .stringConf
    .createOptional

  val YTSAURUS_SQUASHFS_ENABLED = ConfigBuilder("spark.ytsaurus.squashfs.enabled")
    .version("2.6.0")
    .booleanConf
    .createWithDefault(false)

  val YTSAURUS_MONIUM_PROJECT = ConfigBuilder("spark.ytsaurus.monium.project")
    .doc("Monium project for SPYT logs and metrics. Unified Agent defaults to yt.")
    .version("2.12.1")
    .stringConf
    .createOptional

  val YTSAURUS_MONIUM_TVM_CLIENT_ID = ConfigBuilder("spark.ytsaurus.monium.tvm.clientId")
    .doc("TVM application ID required together with the tvm_logs secret to send logs to Monium.")
    .version("2.12.1")
    .stringConf
    .createOptional

  val YTSAURUS_METRICS_ENABLED = ConfigBuilder("spark.ytsaurus.metrics.enabled")
    .version("2.7.0")
    .booleanConf
    .createWithDefault(false)

  val YT_METRICS_PULL_PORT = ConfigBuilder("spark.ytsaurus.metrics.pull.port")
    .version("2.7.0")
    .intConf
    .createWithDefault(27100)

  val YT_METRICS_AGENT_PULL_PORT = ConfigBuilder("spark.ytsaurus.metrics.agent.pull.port")
    .version("2.7.0")
    .intConf
    .createWithDefault(27101)

  val YTSAURUS_CLIENT_TIMEOUT = ConfigBuilder("spark.ytsaurus.client.rpc.timeout")
    .version("2.6.0")
    .timeConf(TimeUnit.MILLISECONDS)
    .createOptional

  val YTSAURUS_RPC_JOB_PROXY_ENABLED = ConfigBuilder("spark.ytsaurus.rpc.job.proxy.enabled")
    .version("2.6.0")
    .booleanConf
    .createWithDefault(true)

  val YTSAURUS_JAVA_HOME = ConfigBuilder("spark.ytsaurus.java.home")
    .doc("Path to java home on YTsaurus cluster")
    .version("2.6.0")
    .stringConf
    .createWithDefault(s"/opt/jdk${Runtime.version().feature()}")

  val YTSAURUS_SHUFFLE_ENABLED = ConfigBuilder("spark.ytsaurus.shuffle.enabled")
    .version("2.7.2")
    .booleanConf
    .createWithDefault(false)

  val YTSAURUS_SPARK_VERSION = ConfigBuilder("spark.ytsaurus.spark.version")
    .doc("Override Spark version to use for driver operation in cluster mode. " +
      "If not specified, uses version from local Spark installation. " +
      "Only supported in cluster mode (--deploy-mode cluster).")
    .version("2.8.2")
    .stringConf
    .createOptional

  val YTSAURUS_SPARK_DRIVER_OPERATION_ALIAS = ConfigBuilder("spark.ytsaurus.driver.operation.alias")
    .doc("Custom driver operation alias. Starts with prefix \"*\"")
    .version("2.9.0")
    .stringConf
    .createOptional

  val YTSAURUS_LOGS_EXPORT_ENABLED = ConfigBuilder("spark.ytsaurus.logs.export.enabled")
    .doc("Enable or disable logs export to Monium")
    .version("2.10.1")
    .booleanConf
    .createWithDefault(false)
}
