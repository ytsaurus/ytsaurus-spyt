
package org.apache.spark.scheduler.cluster.ytsaurus

import org.apache.spark.deploy.ytsaurus.Config._
import org.apache.spark.deploy.ytsaurus.YTsaurusUtils.isShell
import org.apache.spark.deploy.ytsaurus.{ApplicationArguments, Config, YTsaurusUtils}
import tech.ytsaurus.spyt.logging.Logging
import org.apache.spark.internal.config._
import org.apache.spark.launcher.{JavaModuleOptions, SparkLauncher}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.rpc.RpcEndpointAddress
import org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend
import org.apache.spark.scheduler.cluster.ytsaurus.YTsaurusOperationManager.{logDebug, logError}
import org.apache.spark.util.Utils.splitCommandString
import org.apache.spark.util.{Utils, VersionUtils}
import org.apache.spark.{SparkConf, SparkContext, SparkException}
import tech.ytsaurus.client.{YTsaurusClient, YTsaurusClientConfig}
import tech.ytsaurus.client.operations.{Spec, VanillaSpec}
import tech.ytsaurus.client.request.{CompleteOperation, GetOperation, PatchOperationSpec, VanillaOperation}
import tech.ytsaurus.client.rpc.{RpcOptions, YTsaurusClientAuth}
import tech.ytsaurus.core.GUID
import tech.ytsaurus.core.cypress.YPath
import tech.ytsaurus.spyt.{BuildInfo, SparkAdapter, SparkVersionUtils}
import tech.ytsaurus.spyt.wrapper.{YtWrapper, Utils => YtUtils}
import tech.ytsaurus.spyt.wrapper.Utils.{bashCommand, ytHostIpBashInlineWrapper}
import tech.ytsaurus.ysontree._

import java.net.URI
import java.nio.file.Paths
import java.time.Duration
import java.util.{Locale, Properties}
import scala.jdk.CollectionConverters._
import scala.collection.mutable
import scala.util.Properties.{versionNumberString => scalaVersion}
import scala.util.Try


private[spark] class YTsaurusOperationManager(
  val ytClient: YTsaurusClient,
  token: String,
  layerPaths: YTreeNode,
  filePaths: YTreeNode,
  environment: YTreeMapNode,
  prepareEnvCommand: String,
  sparkClassPath: String,
  javaCommand: String,
  ytsaurusJavaOptionsBash: String) extends Logging {

  import YTsaurusOperationManager._

  def startDriver(conf: SparkConf, appArgs: ApplicationArguments): YTsaurusOperation = {
    if (ytClient.existsNode(TASK_PROXY_CONFIG_PATH).join()) {
      val config = ytClient.getNode(TASK_PROXY_CONFIG_PATH).join().mapNode()
      conf.set(TASK_PROXY_BASE_DOMAIN, config.getString("base_domain"))
    }
    val opParams = driverParams(conf, appArgs)
    val operation = startVanillaOperation(createSpec(conf, DRIVER_TASK, opParams))
    conf.set(Config.DRIVER_OPERATION_ID, operation.id.toString)
    logInfo(s"Driver operation ID: ${operation.id}")
    operation
  }

  def startExecutors(sc: SparkContext,
                     appId: String,
                     resourceProfile: ResourceProfile,
                     numExecutors: Int): YTsaurusOperation = {
    logDebug(s"[AppId: $appId] Requesting executors")
    val opParams = executorParams(sc.conf, appId, resourceProfile, numExecutors)
    logDebug(s"[AppId: $appId] Executor parameters ")
    val jobSpec = createSpec(sc.conf, EXECUTOR_TASK, opParams)
    val operation = YtUtils.runWithRetry(
      () => startVanillaOperation(jobSpec),
      maxRetries = sc.conf.get(EXECUTOR_OPERATION_START_MAX_RETRIES))
    logDebug(s"[AppId: $appId] Vanilla operation has been successfully started")
    sc.conf.set(Config.EXECUTOR_OPERATION_ID, operation.id.toString)
    logInfo(s"[AppId: $appId] Executor operation ID: ${operation.id}")
    operation
  }

  def getOperationStatus(operationId: Option[String]): Option[String] = {
    if (operationId.isEmpty) {
      return None
    }
    val op = YTsaurusOperation(GUID.valueOf(operationId.get))
    val opState = YTsaurusOperationManager.getOperationState(
      YTsaurusOperationManager.getOperation(op, ytClient)
    )
    Some(opState)
  }

  def setOperationDescription(operation: YTsaurusOperation, description: Map[String, String]): Unit = {
    YtWrapper.updateOperationDescription(operation.id, description)(ytClient)
  }

  def setOperationWebUi(operation: YTsaurusOperation, url: String): Unit = {
    YtWrapper.updateOperationDescriptionUrl(operation.id, WEB_UI_KEY, url)(ytClient)
  }

  def stopExecutors(sc: SparkContext): Unit = {
    sc.conf.getOption(Config.EXECUTOR_OPERATION_ID).foreach { opId =>
      val operation = YTsaurusOperation(GUID.valueOf(opId))
      if (!isFinalState(getOperationState(getOperation(operation, ytClient)))) {
        val completeRequest = CompleteOperation.builder().setOperationId(operation.id).build()
        ytClient.completeOperation(completeRequest).join()
      }
    }
  }

  def close(): Unit = {
    logInfo("Closing YTsaurus operation manager")
    ytClient.close()
  }

  private def startVanillaOperation(jobSpec: VanillaSpec): YTsaurusOperation = {
    val operationSpec = VanillaOperation.builder().setSpec(jobSpec).build()
    val runningOperation = ytClient.startVanilla(operationSpec).get()
    val operationId = runningOperation.getId
    YTsaurusOperation(operationId)
  }

  private[ytsaurus] def createSpec(conf: SparkConf, taskName: String, opParams: OperationParameters,
                                   processEnv: Map[String, String] = sys.env): VanillaSpec = {
    val opSpecBuilder: VanillaSpec.BuilderBase[_] = VanillaSpec.builder()
    opSpecBuilder.setTask(taskName, opParams.taskSpec)

    val additionalSpecParameters = conf.getOption(s"spark.ytsaurus.$taskName.operation.parameters")
      .map(YTreeTextSerializer.deserialize(_).asMap().asScala).getOrElse(mutable.HashMap[String, YTreeNode]())

    val secureVault = additionalSpecParameters.getOrElseUpdate("secure_vault", YTree.mapBuilder().buildMap())
    val secureVaultMap = secureVault.mapNode().asMap()
    secureVaultMap.putIfAbsent("YT_TOKEN", YTree.stringNode(token))
    if (conf.get(YTSAURUS_DOCKER_IMAGE).isDefined && !secureVaultMap.containsKey("docker_auth")) {
      getDockerAuth(processEnv).foreach(secureVaultMap.put("docker_auth", _))
    }
    opParams.secrets.foreach { case (key, value) =>
      secureVaultMap.put(key, YTree.stringNode(value))
    }

    if (conf.get(YTSAURUS_LOGS_EXPORT_ENABLED)) {
      logDebug("Initializing YT logs environment")
      val clientId = conf.get(YTSAURUS_MONIUM_TVM_CLIENT_ID).filter(_.nonEmpty).getOrElse {
        throw new IllegalArgumentException(s"${YTSAURUS_MONIUM_TVM_CLIENT_ID.key} is required for TVM log export.")
      }
      if (taskName == EXECUTOR_TASK) {
        processEnv.get(s"YT_SECURE_VAULT_$TVM_LOGS_KEY").filter(_.nonEmpty).foreach { secret =>
          secureVaultMap.put(TVM_LOGS_KEY, YTree.stringNode(secret))
        }
      }
      val secret = Option(secureVaultMap.get(TVM_LOGS_KEY))
      if (secret.exists(node => node.isStringNode && node.stringValue().nonEmpty)) {
        environment.put("SPYT_MONIUM_TVM_CLIENT_ID", YTree.stringNode(clientId))
        enrichLogsEnvironment(conf, environment)
      } else {
        logError(s"Skipping log export for $taskName: missing TVM secret in secure_vault.$TVM_LOGS_KEY")
      }
    }

    additionalSpecParameters.getOrElseUpdate("max_failed_job_count", YTree.integerNode(opParams.maxFailedJobCount))
    additionalSpecParameters.getOrElseUpdate("preemption_mode", YTree.stringNode("normal"))
    additionalSpecParameters.getOrElseUpdate(
      "title", YTree.stringNode(s"Spark $taskName for ${conf.get("spark.app.name")}${opParams.attemptId}")
    )
    if (taskName == DRIVER_TASK && conf.contains(Config.YTSAURUS_SPARK_DRIVER_OPERATION_ALIAS)) {
      additionalSpecParameters.update(
        "alias", YTree.stringNode(conf.get(Config.YTSAURUS_SPARK_DRIVER_OPERATION_ALIAS).get)
      )
    }

    val annotations = SpecificationUtils.getAnnotationsAsYTreeMapNode(conf, taskName)
    annotations.asMap().putIfAbsent("is_spark", YTree.booleanNode(true))
    val specAnnotationsNode = additionalSpecParameters.getOrElseUpdate("annotations", YTree.mapBuilder().buildMap())
    if (taskName == DRIVER_TASK && isDriverTaskProxyEnabled(conf)) {
      // The task proxy's legacy direct-submit discovery reads the UI link as a backend address.
      val title = additionalSpecParameters("title").stringValue()
      if (title.startsWith("Spark driver for")) {
        additionalSpecParameters.update("title", YTree.stringNode(title.replaceFirst("Spark driver for", "Spark driver")))
      }
      val taskProxy = YTreeTextSerializer.deserialize(
        "{enabled=%true;tasks_info={driver={ui={protocol=http;port_index=0}}}}")
      specAnnotationsNode.mapNode().put("task_proxy", taskProxy)
    }
    if (specAnnotationsNode.isMapNode) {
      annotations.asMap().forEach(specAnnotationsNode.mapNode().asMap().putIfAbsent)
    }
    conf.get(YTSAURUS_POOL).foreach(pool => additionalSpecParameters.getOrElseUpdate("pool", YTree.stringNode(pool)))
    opSpecBuilder.setAdditionalSpecParameters(additionalSpecParameters.asJava)
    opSpecBuilder.build()
  }

  private[ytsaurus] def driverParams(conf: SparkConf, appArgs: ApplicationArguments): OperationParameters = {
    val driverMemoryMiB = conf.get(DRIVER_MEMORY)

    val netOptBash = conf.get(YTSAURUS_NETWORK_PROJECT)
      .map(_ => s""""-D${DRIVER_HOST_ADDRESS.key}=${ytHostIpBashInlineWrapper("YT_IP_ADDRESS_DEFAULT")}"""")
      .getOrElse("")

    val driverOpts = splitCommandString(conf.get(DRIVER_JAVA_OPTIONS).getOrElse(""))

    val additionalArgs: Seq[String] = appArgs.mainAppResourceType match {
      case "python" =>
        val pythonFile = Paths.get(appArgs.mainAppResource.get).getFileName.toString
        val suppliedFiles = (conf.get(FILES) ++ conf.get(SUBMIT_PYTHON_FILES)).map { fileName =>
          s"$$HOME/${Paths.get(fileName).getFileName.toString}"
        }
        val pyFiles = (Seq("$HOME/spyt-package/python") ++ suppliedFiles).mkString(",")
        Seq(pythonFile, pyFiles)
      case _ => Seq.empty
    }

    val additionalArgsString = additionalArgs.map(arg => s""""$arg"""").mkString(" ")

    val filterKey: String => Boolean = {
      val pattern = conf.get(SECRET_REDACTION_PATTERN)
      key => pattern.findFirstIn(key).isEmpty
    }
    val sparkJavaOpts = SparkAdapter.instance.sparkJavaOpts(conf, filterKey)
    val secrets = conf.getAll.filter { case (k, _) => !filterKey(k) }.map {
      case (k, v) => k.toUpperCase(Locale.ROOT).replace('.', '_') -> v
    }

    var driverCommand = (
      s"$prepareEnvCommand && ${bashCommand(javaCommand, s"-Xmx${driverMemoryMiB}m", "-cp")}"
        + s""" "$sparkClassPath" ${bashCommand(sparkJavaOpts: _*)}"""
        + s""" "-D${Config.DRIVER_OPERATION_ID}=$$YT_OPERATION_ID""""
        + s" $netOptBash"
        + s" $ytsaurusJavaOptionsBash ${bashCommand(driverOpts ++ splitCommandString(JavaModuleOptions.defaultModuleOptions()): _*)}"
        + s" org.apache.spark.deploy.ytsaurus.DriverWrapper ${bashCommand(appArgs.mainClass)}"
        + s" $additionalArgsString ${bashCommand(appArgs.driverArgs: _*)}"
      )

    driverCommand = addRedirectToStderrIfNeeded(conf, driverCommand)

    val overheadFactor = if (appArgs.mainAppResourceType == "java") {
      MEMORY_OVERHEAD_FACTOR
    } else {
      NON_JVM_MEMORY_OVERHEAD_FACTOR
    }

    val memoryOverheadMiB = conf
      .get(DRIVER_MEMORY_OVERHEAD)
      .getOrElse(math.max(
        (overheadFactor * driverMemoryMiB).toInt,
        SparkAdapter.instance.driverMemoryOverheadMinMib(conf)
      ))

    val memoryLimit = (driverMemoryMiB + memoryOverheadMiB) * MIB

    conf.get(YTSAURUS_PYTHON_BINARY_ENTRY_POINT).foreach { ep =>
      environment.put("Y_PYTHON_ENTRY_POINT", YTree.stringNode(ep))
    }

    environment.put("SPARK_USER", YTree.stringNode(YTsaurusUtils.getUser(conf)))

    conf.getAllWithPrefix("spark.ytsaurus.driverEnv.").foreach { v =>
      environment.put(v._1, YTree.stringNode(v._2))
    }

    val spec: Spec = (specBuilder, _, _) => {
      specBuilder.beginMap()
        .key("command").value(driverCommand)
        .key("job_count").value(1)
        .key("cpu_limit").value(conf.get(DRIVER_CORES))
        .key("memory_limit").value(memoryLimit)
      setCommonSpecParams(specBuilder, conf, DRIVER_TASK).endMap()
    }

    OperationParameters(spec, conf.get(YTSAURUS_MAX_DRIVER_FAILURES), "", secrets)
  }

  private def addRedirectToStderrIfNeeded(conf: SparkConf, cmd: String): String = {
    if (conf.get(YTSAURUS_REDIRECT_STDOUT_TO_STDERR)) {
      cmd + " 1>&2"
    } else {
      cmd
    }
  }


  private[ytsaurus] def executorParams(conf: SparkConf, appId: String, resourceProfile: ResourceProfile,
                                       numExecutors: Int): OperationParameters = {

    val isPythonApp = conf.get(YTSAURUS_IS_PYTHON) || conf.get(YTSAURUS_PYTHON_EXECUTABLE).isDefined

    val driverUrl = RpcEndpointAddress(
      conf.get(DRIVER_HOST_ADDRESS),
      conf.getInt(DRIVER_PORT.key, DEFAULT_DRIVER_PORT),
      CoarseGrainedSchedulerBackend.ENDPOINT_NAME).toString

    val execResources = SparkAdapter.instance.getResourcesForClusterManager(
      resourceProfile,
      MEMORY_OVERHEAD_FACTOR,
      conf,
      isPythonApp).asInstanceOf[ResourceProfile.ExecutorResourcesOrDefaults]

    val sparkJavaOpts = SparkAdapter.instance.sparkJavaOpts(conf, SparkConf.isExecutorStartupConf)

    val executorOpts = splitCommandString(conf.get(EXECUTOR_JAVA_OPTIONS).getOrElse(""))

    if (conf.get(YTSAURUS_PYTHON_EXECUTABLE).isDefined) {
      environment.put("PYSPARK_EXECUTOR_PYTHON", YTree.stringNode(conf.get(YTSAURUS_PYTHON_EXECUTABLE).get))
    }

    if (conf.get(YTSAURUS_IS_PYTHON_BINARY)) {
      val executableFileName = conf.get(YTSAURUS_PYTHON_BINARY_FILE).getOrElse(conf.get(SPARK_PRIMARY_RESOURCE))
      val binaryExecutable = Paths.get(executableFileName).getFileName.toString
      environment.put("Y_BINARY_EXECUTABLE", YTree.stringNode(s"$$(SandboxPath)/$binaryExecutable"))
    }

    conf.getExecutorEnv.foreach { v =>
      environment.put(v._1, YTree.stringNode(v._2))
    }

    environment.put(EXECUTOR_APP_ID_ENV, YTree.stringNode(appId))

    val execCores = SparkAdapter.instance.getExecutorCores(execResources)

    val hostname = conf.get(YTSAURUS_NETWORK_PROJECT)
      .map(_ => s"${ytHostIpBashInlineWrapper("YT_IP_ADDRESS_DEFAULT")}")
      .getOrElse("$HOSTNAME")

    var executorCommand = (
      s"$prepareEnvCommand && ${bashCommand(javaCommand, "-cp")}"
        + s""" "$sparkClassPath" -Xmx${execResources.executorMemoryMiB}m"""
        + s" ${bashCommand(sparkJavaOpts: _*)} $ytsaurusJavaOptionsBash ${bashCommand(executorOpts: _*)}"
        + s" org.apache.spark.executor.YTsaurusCoarseGrainedExecutorBackend"
        + s" --driver-url ${bashCommand(driverUrl)}"
        + """ --executor-id "$YT_TASK_JOB_INDEX""""
        + s" --cores ${bashCommand(execCores.toString)}"
        + s" --app-id ${bashCommand(appId)}"
        + s""" --hostname "${hostname}""""
      )

    executorCommand = addRedirectToStderrIfNeeded(conf, executorCommand)

    val memoryLimit = execResources.totalMemMiB * MIB
    val gpuLimit = execResources.customResources.get("gpu").map(_.amount).getOrElse(0L)

    val spec: Spec = (specBuilder, _, _) => {
      specBuilder.beginMap()

      setCommonSpecParams(specBuilder, conf, EXECUTOR_TASK)

      specBuilder.key("command").value(executorCommand)
        .key("job_count").value(numExecutors)
        .key("cpu_limit").value(execCores)
        .key("memory_limit").value(memoryLimit)
        .key("restart_completed_jobs").value(false.toString)

      if (gpuLimit > 0) {
        specBuilder
          .key("gpu_limit").value(gpuLimit)
          .key("cuda_toolkit_version").value(conf.get(YTSAURUS_CUDA_VERSION).get)
      }

      specBuilder.endMap()
    }

    val attemptId = s" [${sys.env.getOrElse("YT_TASK_JOB_INDEX", "0")}]"
    OperationParameters(spec, conf.get(YTSAURUS_MAX_EXECUTOR_FAILURES) * numExecutors, attemptId, Nil)
  }


  private def setCommonSpecParams(specBuilder: YTreeBuilder, conf: SparkConf, taskName: String): YTreeBuilder = {
    val customParameters = conf.getOption(s"spark.ytsaurus.$taskName.task.parameters")
      .map(value => YTreeTextSerializer.deserialize(value).asMap().asScala.toMap)
      .getOrElse(Map.empty)
    val taskParameters = if (taskName == DRIVER_TASK && isDriverTaskProxyEnabled(conf)) {
      val portCount = customParameters.get("port_count").map(_.intValue()).getOrElse(0)
      customParameters.updated("port_count", YTree.integerNode(math.max(1, portCount)))
    } else {
      customParameters
    }
    taskParameters.foreach { case (key, value) =>
      specBuilder.key(key).value(value)
    }

    conf.get(YTSAURUS_MONIUM_PROJECT).foreach { project =>
      environment.put("SPYT_MONIUM_PROJECT", YTree.stringNode(project))
    }

    specBuilder
      .key("layer_paths").value(layerPaths)
      .key("file_paths").value(filePaths)
      .key("environment").value(environment)
      .key("memory_reserve_factor").value(1.0)
      .key("enable_rpc_proxy_in_job_proxy").value(conf.get(YTSAURUS_RPC_JOB_PROXY_ENABLED))
      .key("enable_shuffle_service_in_job_proxy").value(conf.get(YTSAURUS_SHUFFLE_ENABLED))

    conf.get(YTSAURUS_DOCKER_IMAGE).foreach { dockerImage =>
      specBuilder.key("docker_image").value(dockerImage)
    }

    conf.get(YTSAURUS_NETWORK_PROJECT).foreach { networkProject =>
      specBuilder.key("network_project").value(networkProject)
    }

    specBuilder
  }
}

private[spark] object YTsaurusOperationManager extends Logging {

  private[ytsaurus] def getDockerAuth(env: Map[String, String]): Option[YTreeNode] = {
    env.get("SPYT_DOCKER_AUTH")
      .map(value => YTreeTextSerializer.deserialize(value).mapNode(): YTreeNode)
      .orElse(env.get("YT_SECURE_VAULT").flatMap { vault =>
        Option(YTreeTextSerializer.deserialize(vault).mapNode().asMap().get("docker_auth"))
      })
  }

  def create(ytProxy: String, conf: SparkConf, networkName: Option[String], proxyRole: Option[String]): YTsaurusOperationManager = {
    logDebug("Entering YTsaurusOperationManager.create")
    val token = YTsaurusUtils.getToken(conf)
    logDebug("User and token were retrieved, now creating YTsaurus client")
    val ytClient: YTsaurusClient = buildClient(ytProxy, token, networkName, proxyRole, conf)
    logDebug("YTsaurus client has been successfully created")

    try {
      val globalConfigPath = conf.get(GLOBAL_CONFIG_PATH)
      logDebug("Retrieving global SPYT config")
      val globalConfig: YTreeMapNode = getDocument(ytClient, globalConfigPath)
      logDebug("Global SPYT config has been successfully retrieved")
      val isSquashFs = conf.get(YTSAURUS_SQUASHFS_ENABLED)

      if (!conf.contains(SPYT_VERSION)) {
        conf.set(SPYT_VERSION, BuildInfo.version)
      }
      val spytVersion = conf.get(SPYT_VERSION.key)
      logInfo(s"Used SPYT version: $spytVersion")
      val environment = globalConfig.getMap("environment")
      val javaHome = conf.get(YTSAURUS_JAVA_HOME)
      environment.put("JAVA_HOME", YTree.stringNode(javaHome))

      val releaseConfigPath = s"${conf.get(RELEASE_CONFIG_PATH)}/$spytVersion/${conf.get(LAUNCH_CONF_FILE)}"

      logDebug("Retrieving release SPYT config")
      val releaseConfig: YTreeMapNode = getDocument(ytClient, releaseConfigPath)
      logDebug("Release SPYT config has been successfully retrieved")

      val sparkVersionOverride = conf.getOption(Config.YTSAURUS_SPARK_VERSION.key).filter(_.nonEmpty)
      val deployMode = conf.get(SUBMIT_DEPLOY_MODE)

      require(!(sparkVersionOverride.isDefined && deployMode == "client"), "spark.ytsaurus.spark.version is only supported in cluster mode")

      val sv = sparkVersionOverride.getOrElse(org.apache.spark.SPARK_VERSION_SHORT)
      val (svMajor, svMinor, svPatch) = VersionUtils.majorMinorPatchVersion(sv).get
      val distrRootPath = Seq(conf.get(SPARK_DISTRIBUTIVES_PATH), svMajor, svMinor, svPatch).mkString("/")
      val distrExtension = if (isSquashFs) ".squashfs" else ".tgz"
      logDebug("Looking for SPYT distributive path on cypress")
      val distrPathOpt = Some(distrRootPath).filter(path => ytClient.existsNode(path).join()).flatMap { path =>
        val distrRootContents = ytClient.listNode(path).join().asList()
        distrRootContents.asScala.find(_.stringValue().endsWith(distrExtension))
      }

      if (distrPathOpt.isEmpty) {
        throw new SparkException(s"Spark $sv ${distrExtension.substring(1)} distributive doesn't exist " +
          s"at path $distrRootPath on cluster $ytProxy")
      }

      val sparkDistr = distrPathOpt.get.stringValue()
      logDebug(s"SPYT distributive was found at ${sparkDistr}")

      val filePaths = if (conf.contains(DRIVER_OPERATION_ID)) {
        val driverOpId = conf.get(DRIVER_OPERATION_ID)
        val driverOperation = getOperation(YTsaurusOperation(GUID.valueOf(driverOpId)), ytClient)
        getDriverFilePaths(driverOperation)
      } else {
        val filePathsList = releaseConfig.getListO("file_paths").orElse(YTree.listBuilder().buildList())

        applicationFiles(conf, localFileToCacheUploader(conf, ytClient)).foreach { appFile =>
          val node = YTree.stringNode(appFile.ytPath)
          node.putAttribute("file_name", YTree.stringNode(appFile.downloadName))
          if (appFile.isExecutable) {
            node.putAttribute("executable", YTree.booleanNode(true))
          }
          filePathsList.add(node)
        }

        rewriteFileConfigs(conf)

        if (isSquashFs) {
          val spytPackagePosOpt = (0 until filePathsList.size())
            .find(i => filePathsList.getString(i).endsWith("spyt-package.zip"))
          spytPackagePosOpt.foreach(pos => filePathsList.remove(pos))
        } else {
          filePathsList.add(YTree.stringNode(s"$distrRootPath/$sparkDistr"))
        }

        filePathsList
      }

      val layerPaths = getLayerPaths(conf, releaseConfig, s"$distrRootPath/$sparkDistr")

      enrichSparkConf(conf, releaseConfig)
      enrichSparkConf(conf, globalConfig)

      val javaCommand = s"$javaHome/bin/java"
      val home = "$(SandboxPath)"
      val sparkHome = if (isSquashFs) "/usr/lib/spark" else s"$home/spark"
      val spytHome = if (isSquashFs) "/usr/lib/spyt" else s"$home/spyt-package"
      val scalaBaseVersion = scalaVersion.substring(0, scalaVersion.lastIndexOf("."))
      environment.put("SPARK_HOME", YTree.stringNode(sparkHome))
      environment.put("SPYT_HOME", YTree.stringNode(spytHome))
      val sparkClassPath = Seq(
        "$HOME/*", "$SPYT_HOME/conf/", s"$$SPYT_HOME/jars/scala-$scalaBaseVersion/*",
        "$SPYT_HOME/jars/common/*", "$SPARK_HOME/jars/*"
      ).mkString(":")

      if (conf.get(Config.YTSAURUS_METRICS_ENABLED)) {
        enrichMetricsEnvironment(conf, environment)
      }

      if (conf.get(YTSAURUS_IS_PYTHON_BINARY)) {
        val pyBinaryWrapper = YTree.stringNode(YTsaurusUtils.pythonBinaryWrapperPath(spytHome))
        environment.put("PYSPARK_EXECUTOR_PYTHON", pyBinaryWrapper)
        if (conf.get(SUBMIT_DEPLOY_MODE) == "cluster") {
          environment.put("PYSPARK_DRIVER_PYTHON", pyBinaryWrapper)
        }
      } else {
        environment.put("PYTHONPATH", YTree.stringNode(s"$spytHome/python"))
      }
      environment.put(
        "SPARK_YT_RPC_JOB_PROXY_ENABLED",
        YTree.stringNode(conf.get(YTSAURUS_RPC_JOB_PROXY_ENABLED).toString)
      )

      conf.set("spark.executor.resource.gpu.discoveryScript", "$SPYT_HOME/bin/getGpusResources.sh")

      var ytsaurusJavaOptionsBash = s"$$(cat $$SPYT_HOME/conf/java-opts)"
      if (conf.getBoolean("spark.hadoop.yt.preferenceIpv6.enabled", defaultValue = false)) {
        if (SparkVersionUtils.lessThan("3.4.0")) {
          ytsaurusJavaOptionsBash += " -Djava.net.preferIPv6Addresses=true"
        } else {
          val driverJavaOptions = conf.get(DRIVER_JAVA_OPTIONS).getOrElse("")
          if (!driverJavaOptions.contains("java.net.preferIPv6Addresses")) {
            conf.set(DRIVER_JAVA_OPTIONS, s"-Djava.net.preferIPv6Addresses=true $driverJavaOptions")
          }
        }
      }

      if (!conf.contains(YTSAURUS_CUDA_VERSION)) {
        val cudaVersion = globalConfig.getStringO("cuda_toolkit_version").orElse("11.0")
        conf.set(YTSAURUS_CUDA_VERSION, cudaVersion)
      }

      val prepareEnvParameters = if (isSquashFs) {
        "--use-squashfs"
      } else {
        s"""--spark-home "$$HOME" --spark-distributive $sparkDistr"""
      }

      val prepareEnvCommand = s"./setup-spyt-env.sh $prepareEnvParameters " +
        "&& export SPARK_LOCAL_DIRS=\"${YT_SPARK_LOCAL_DIRS:-/tmp}/${YT_OPERATION_ID}\"" // TODO: make a pretty filling

      logDebug("Creating YTsaurusOperationManager instance")
      new YTsaurusOperationManager(
        ytClient,
        token,
        layerPaths,
        filePaths,
        environment,
        prepareEnvCommand,
        sparkClassPath,
        javaCommand,
        ytsaurusJavaOptionsBash,
      )
    } catch {
      case t: Throwable =>
        ytClient.close()
        throw t
    }
  }

  def getOperation(operation: YTsaurusOperation, ytClient: YTsaurusClient): YTreeNode = {
    val request = GetOperation.builder().setOperationId(operation.id).build()
    ytClient.getOperation(request).join()
  }

  def patchOperation(operation: YTsaurusOperation, newTotalJobsCount: Int, ytClient: YTsaurusClient): Boolean = {
    Try {
      val req = PatchOperationSpec.builder()
        .setOperationId(operation.id)
        .addPatch(YPath.relative("/tasks/executor/job_count"), YTree.builder.value(newTotalJobsCount).build)
        .build()

      ytClient.patchOperationSpec(req).get()
      true
    }.recover {
      case ex: Exception =>
        logWarning(s"Patch failed: ${ex.getMessage}")
        false
    }.get
  }

  private[ytsaurus] def getLayerPaths(conf: SparkConf,
                                      releaseConfig: YTreeMapNode,
                                      sparkDistr: String): YTreeNode = {
    val layerPaths = YTree.listBuilder().buildList()

    conf.get(YTSAURUS_EXTRA_PORTO_LAYER_PATHS).foreach(extraLayers => {
      extraLayers.split(',').foreach(layer => {
        layerPaths.add(YTree.stringNode(layer))
      })
    })

    var layerPathsKey = "layer_paths"

    if (conf.get(YTSAURUS_SQUASHFS_ENABLED)) {
      layerPaths.add(YTree.stringNode(s"${releaseConfig.getString("spark_yt_base_path")}/spyt-package.squashfs"))
      layerPaths.add(YTree.stringNode(sparkDistr))
      layerPathsKey = "squashfs_layer_paths"
    }

    val defaultLayers: YTreeListNode = releaseConfig.getListO(layerPathsKey).orElse(YTree.listBuilder().buildList())

    if (conf.contains(YTSAURUS_PORTO_LAYER_PATHS)) {
      conf.get(YTSAURUS_PORTO_LAYER_PATHS).foreach(layers => {
        layers.split(',').foreach(layer => {
          layerPaths.add(YTree.stringNode(layer))
        })
      })
    } else {
      defaultLayers.forEach(layer => {
        layerPaths.add(YTree.stringNode(layer.stringValue()))
      })
    }

    layerPaths
  }

  private[ytsaurus] def getDocument(ytClient: YTsaurusClient, path: String): YTreeMapNode = {
    if (ytClient.existsNode(path).join()) {
      ytClient.getNode(path).join().mapNode()
    } else {
      logWarning(s"Document at path $path does not exist")
      YTree.mapBuilder().buildMap()
    }
  }

  private[ytsaurus] case class ApplicationFile(ytPath: String,
                                               targetName: Option[String] = None,
                                               isArchive: Boolean = false,
                                               isExecutable: Boolean = false,
                                               originName: Option[String] = None) {
    private def effectiveOriginName: String = originName.getOrElse(ytPath.split('/').last)

    private def originExtension: String = effectiveOriginName.split("\\.", 2).last

    private[ytsaurus] def localName: String = targetName.getOrElse(effectiveOriginName)

    def downloadName: String = if (isArchive) s"$localName-arc-dep.$originExtension" else localName
  }

  private val YT_PATH_PREFIX = "yt:/"

  type UploadToCache = String => String

  def localFileToCacheUploader(conf: SparkConf, ytClient: YTsaurusClient): UploadToCache = (path: String) => {
    val remoteTempFilesDirectory = conf.get(Config.YTSAURUS_REMOTE_TEMP_FILES_DIRECTORY)
    logDebug(s"Uploading ${path} to cypress cache at ${remoteTempFilesDirectory}")
    YtWrapper.uploadFileToCache(path, Duration.ofDays(7), remoteTempFilesDirectory)(ytClient)
  }

  private[ytsaurus] def extractYtFiles(files: Seq[String],
                                       uploadToCache: UploadToCache,
                                       isArchive: Boolean = false): Seq[ApplicationFile] = {
    files.map(fileName => prepareFile(fileName, uploadToCache, isArchive))
  }

  private def prepareFile(fileName: String,
                          uploadToCache: UploadToCache,
                          isArchive: Boolean): ApplicationFile = {
    val parts = fileName.split('#')
    val (sourceName, specifiedName) = parts.length match {
      case 1 => (fileName, None)
      case 2 => (parts.head, Some(parts.last))
      case _ => throw new SparkException(s"Too many '#': $fileName")
    }

    val (ytFileName, targetName, originName) = if (sourceName.startsWith(YT_PATH_PREFIX)) {
      (YtWrapper.formatPath(sourceName), specifiedName, Option.empty[String])
    } else {
      val uri = URI.create(sourceName)
      val sourceFileName = Paths.get(uri.getPath).getFileName.toString
      (uploadToCache(uri.getPath), specifiedName.orElse(Some(sourceFileName)), Some(sourceFileName))
    }
    ApplicationFile(ytFileName, targetName, isArchive, originName = originName)
  }

  // This value is based on these code in Spark:
  // https://github.com/apache/spark/blob/v3.5.3/core/src/main/scala/org/apache/spark/util/Utils.scala#L238
  // https://github.com/apache/spark/blob/v3.5.3/core/src/main/scala/org/apache/spark/deploy/SparkSubmit.scala#L372
  // It is used to exclude caching local files on YTsaurus that were previosly downloaded from cypress when
  // running Spark in client mode
  private val SPARK_TMP_DIR_PREFIX = s"${System.getProperty("java.io.tmpdir")}/spark"

  private[ytsaurus] def applicationFiles(conf: SparkConf, uploadToCache: UploadToCache): Seq[ApplicationFile] = {
    val files = Seq(JARS, FILES, ARCHIVES, SUBMIT_PYTHON_FILES)
      .flatMap(k =>
        extractYtFiles(conf.get(k).filter(res => !res.startsWith(SPARK_TMP_DIR_PREFIX)), uploadToCache, k == ARCHIVES)
      )
    val primaryResource =
      extractYtFiles(
        Option(conf.get(SPARK_PRIMARY_RESOURCE)).filter(res => res != SparkLauncher.NO_RESOURCE && !isShell(res)).toSeq,
        uploadToCache
      ).map(_.copy(isExecutable = conf.get(YTSAURUS_IS_PYTHON_BINARY)))

    (files ++ primaryResource).distinct
  }

  private def rewriteFilePath(original: String, isArchive: Boolean): String = {
    val sourceName = original.split('#').head
    if (original.startsWith(SPARK_TMP_DIR_PREFIX) || sourceName.startsWith(YT_PATH_PREFIX)) {
      original
    } else {
      val noUpload: UploadToCache = identity
      val appFile = prepareFile(original, noUpload, isArchive)
      if (isArchive) s"./${appFile.downloadName}#${appFile.localName}" else s"./${appFile.downloadName}"
    }
  }

  private[ytsaurus] def rewriteFileConfigs(conf: SparkConf): Unit = {
    Seq(JARS, FILES, ARCHIVES, SUBMIT_PYTHON_FILES).foreach { key =>
      val files = conf.get(key)
      if (files.nonEmpty) {
        conf.set(key, files.map(original => rewriteFilePath(original, key == ARCHIVES)))
      }
    }
  }

  private[ytsaurus] def enrichLogsEnvironment(conf: SparkConf, environment: YTreeMapNode): Unit = {
    val appName = conf.get("spark.app.name")

    val agentPullPort = conf.get(Config.YT_METRICS_AGENT_PULL_PORT).toString
    val envVars = Map(
      "YT_OPERATION_ALIAS" -> appName,
      "ENABLE_MONIUM_LOGS_EXPORT" -> "true",
      "YT_AGENT_STATUS_PORT" -> agentPullPort,
      "YT_APPENDER_TITLE" -> "file"
    )

    envVars.foreach(kv => environment.put(kv._1, YTree.stringNode(kv._2)))
  }

  private[ytsaurus] def enrichMetricsEnvironment(conf: SparkConf, environment: YTreeMapNode): Unit = {
    logDebug(s"Initializing YT metrics environment")
    val sparkConfDir = Option(System.getenv("SPARK_CONF_DIR"))
      .orElse(Option(System.getenv("SPYT_HOME")).map(spytHome => s"$spytHome/conf"))
      .getOrElse(throw new SparkException("SPARK_CONF_DIR or SPYT_HOME is not set"))
    val metricsConfPath = conf.get("spark.metrics.conf", s"$sparkConfDir/metrics.properties")
    logDebug(s"Loading metrics.properties from $metricsConfPath")
    val metricProps = loadPropertiesFromFile(metricsConfPath)

    val solomonPortKey = "*.sink.solomon.solomon_port"
    val metricsSparkPushPort = metricProps.getProperty(solomonPortKey)
    logDebug(s"Solomon port from properties: $metricsSparkPushPort")
    if (metricsSparkPushPort == null || metricsSparkPushPort.isEmpty) {
      throw new SparkException(s"Solomon port is not set in metrics.properties ($metricsConfPath)")
    }

    val metricsPullPort = conf.get(Config.YT_METRICS_PULL_PORT).toString
    val metricsAgentPullPort = conf.get(Config.YT_METRICS_AGENT_PULL_PORT).toString
    val appName = conf.get("spark.app.name")

    conf.set(s"$SPYT_ANNOTATIONS.solomon_resolver_tag", "spark")
    conf.set(s"$SPYT_ANNOTATIONS.solomon_resolver_ports", s"$metricsPullPort,$metricsAgentPullPort")

    val envVars = Map(
      "YT_METRICS_SPARK_PUSH_PORT" -> metricsSparkPushPort,
      "YT_METRICS_PULL_PORT" -> metricsPullPort,
      "YT_AGENT_STATUS_PORT" -> metricsAgentPullPort,
      "YT_OPERATION_ALIAS" -> appName,
      "SPARK_YT_METRICS_ENABLED" -> "true"
    )

    envVars.foreach(kv => environment.put(kv._1, YTree.stringNode(kv._2)))

    logDebug(
      s"""YT metrics environment initialized with:
         |${envVars.map(kv => s"  ${kv._1}: ${kv._2}").mkString("\n")}""".stripMargin
    )
  }

  private[ytsaurus] def enrichSparkConf(conf: SparkConf, ytSparkConfig: YTreeMapNode): Unit = {
    if (ytSparkConfig.containsKey("spark_conf")) {
      ytSparkConfig.getMap("spark_conf").asScala.foreach { entry =>
        if (!conf.contains(entry.getKey)) {
          conf.set(entry.getKey, entry.getValue.stringNode().getValue)
        }
      }
    }

    if (ytSparkConfig.containsKey("enablers")) {
      val enablers = ytSparkConfig.getMap("enablers")
      enablers.keys().forEach { enabler =>
        if (conf.contains(enabler)) {
          val confValue = conf.getBoolean(enabler, defaultValue = false)
          val updatedValue = confValue && enablers.getBool(enabler)
          if (confValue != updatedValue) {
            logWarning(s"Property $enabler was explicitly set to $updatedValue because of cluster settings")
            conf.set(enabler, updatedValue.toString)
          }
        }
      }
    }
  }

  val MEMORY_OVERHEAD_FACTOR = 0.1
  val NON_JVM_MEMORY_OVERHEAD_FACTOR = 0.4
  val DEFAULT_DRIVER_PORT = 27001

  // Executor attribute (SPARK_EXECUTOR_ATTRIBUTE_* environment variable) carrying the id of the application
  // the executor was launched for
  val EXECUTOR_APP_ID_ATTRIBUTE = "SPYT_APP_ID"
  val EXECUTOR_APP_ID_ENV = s"SPARK_EXECUTOR_ATTRIBUTE_$EXECUTOR_APP_ID_ATTRIBUTE"
  val TVM_LOGS_KEY = "tvm_logs"

  val MIB: Long = 1L << 20

  val DRIVER_TASK = "driver"
  val EXECUTOR_TASK = "executor"

  private val finalStates = Set("completed", "failed", "aborted", "lost")

  private val TASK_PROXY_CONFIG_PATH = "//sys/task_proxies/config"

  private def isDriverTaskProxyEnabled(conf: SparkConf): Boolean = {
    conf.contains(TASK_PROXY_BASE_DOMAIN) && conf.getBoolean("spark.ui.enabled", true)
  }

  def driverTaskProxyPath(conf: SparkConf, operationId: String): String = {
    val operationRoute = conf.get(YTSAURUS_SPARK_DRIVER_OPERATION_ALIAS)
      .map(alias => s"alias/${alias.stripPrefix("*")}")
      .getOrElse(s"id/$operationId")
    s"/tasks/$operationRoute/driver/ui"
  }

  val WEB_UI_KEY = "Web UI"
  private val WEB_UI_PATH = List("runtime_parameters", "annotations", "description", WEB_UI_KEY)

  val EXECUTORS_OPERATION_ID_KEY = "Executors operation ID"

  def getOperationState(operation: YTreeNode): String = {
    operation.mapNode().getStringO("state").orElse("undefined")
  }

  private def getDriverFilePaths(operation: YTreeNode): YTreeNode = {
    operation.mapNode().getMap("provided_spec").getMap("tasks").getMap("driver").getList("file_paths")
  }

  def isCompletedState(currentState: String): Boolean = currentState == "completed"

  def isFinalState(currentState: String): Boolean = {
    finalStates.contains(currentState)
  }

  def getWebUIAddress(operation: YTreeNode): Option[String] = {
    val description = WEB_UI_PATH.foldLeft(Some(operation).asInstanceOf[Option[YTreeNode]]) { (yTreeOpt, key) =>
      yTreeOpt.map(_.asMap()).filter(_.containsKey(key)).map(_.get(key))
    }

    description.filter(_.isStringNode).map(_.stringNode().getValue)
  }

  private def buildClient(ytProxy: String,
                          token: String,
                          networkName: Option[String],
                          proxyRole: Option[String],
                          conf: SparkConf
                         ): YTsaurusClient = {
    val builder: YTsaurusClient.ClientBuilder[_ <: YTsaurusClient, _] = YTsaurusClient.builder()
    builder.setCluster(ytProxy)
    conf.get(YTSAURUS_CLIENT_TIMEOUT).foreach { timeoutMilis =>
      val rpcOptions = new RpcOptions
      val timeoutDuration = Duration.ofMillis(timeoutMilis)
      rpcOptions.setGlobalTimeout(timeoutDuration)
      rpcOptions.setStreamingReadTimeout(timeoutDuration)
      rpcOptions.setStreamingWriteTimeout(timeoutDuration)
      builder.setConfig(YTsaurusClientConfig.builder().setRpcOptions(rpcOptions).build())
    }
    networkName.foreach(nn => builder.setProxyNetworkName(nn))
    proxyRole.foreach(pr => builder.setProxyRole(pr))
    if (token != null) {
      builder.setAuth(YTsaurusClientAuth.builder().setToken(token).build())
    }
    builder.build()
  }

  private[this] def loadPropertiesFromFile(path: String): Properties = {
    val properties = new Properties()
    try {
      YtUtils.tryUpdatePropertiesFromFile(path, properties)
    } catch {
      case e: Exception =>
        log.error(s"Error loading configuration file $path", e)
    }
    properties
  }
}

private[spark] case class YTsaurusOperation(id: GUID)

private[spark] case class OperationParameters(taskSpec: Spec,
                                              maxFailedJobCount: Int,
                                              attemptId: String,
                                              secrets: Seq[(String, String)])
