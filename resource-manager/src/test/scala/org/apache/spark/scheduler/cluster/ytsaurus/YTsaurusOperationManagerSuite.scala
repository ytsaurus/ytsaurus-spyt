
package org.apache.spark.scheduler.cluster.ytsaurus

import org.apache.spark.deploy.ytsaurus.{ApplicationArguments, Config}
import org.apache.spark.deploy.ytsaurus.Config._
import org.apache.spark.internal.config.{ARCHIVES, DRIVER_HOST_ADDRESS, DRIVER_PORT, FILES, JARS, SUBMIT_PYTHON_FILES}
import org.apache.spark.launcher.SparkLauncher
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.scheduler.cluster.ytsaurus.YTsaurusOperationManager._
import org.apache.spark.{SparkConf, SparkFunSuite}
import org.scalatest.{BeforeAndAfter, BeforeAndAfterEach}
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks.{Table, forAll}
import tech.ytsaurus.client.operations.Spec
import tech.ytsaurus.ysontree._

import scala.jdk.CollectionConverters._

class YTsaurusOperationManagerSuite extends SparkFunSuite with BeforeAndAfterEach with Matchers {

  private val testSparkConf: SparkConf = {
    new SparkConf()
      .set(DRIVER_HOST_ADDRESS, "some-host")
      .set(DRIVER_PORT, 12345)
  }

  private val testResourceProfile: ResourceProfile = ResourceProfile.getOrCreateDefaultProfile(testSparkConf)

  private var opManagerStub: YTsaurusOperationManager = _
  override def beforeEach(): Unit = {
    super.beforeEach()
    opManagerStub = YTsaurusOperationManagerStub()
  }

  private val baseDriverArgs = ApplicationArguments.fromCommandLineArgs(Array("--main-class", "Main"))

  private def createBaseSparkConf(): SparkConf = {
    new SparkConf()
      .set("spark.app.name", "test-app-name")
  }

  private def getCommandFromTaskSpec(spec: Spec): String = {
    spec.prepare(YTree.builder(), null, null).build().asMap().get("command").stringValue()
  }

  private val expectedExecutorCommand = "./setup-spyt-env.sh --some-key some-value && " +
    """'/usr/bin/java' '-cp' "$HOME/*:/usr/lib/spyt/conf/:/usr/lib/spyt/jars/scala-2.13/*""" +
    """:/usr/lib/spyt/jars/common/*:/usr/lib/spark/jars/*" """ +
    "-Xmx1024m '-Dspark.driver.port=12345'   " +
    "org.apache.spark.executor.YTsaurusCoarseGrainedExecutorBackend " +
    """--driver-url 'spark://CoarseGrainedScheduler@some-host:12345' --executor-id "$YT_TASK_JOB_INDEX" """ +
    """--cores '1' --app-id 'appId' --hostname "$HOSTNAME""""

  test("Generate application files for python spark-submit in cluster mode") {
    val conf = new SparkConf()
    conf.set(SUBMIT_PYTHON_FILES, Seq("yt:/path/to/my/super/lib.zip"))
    conf.set(SPARK_PRIMARY_RESOURCE, "yt:///path/to/my/super/app.py")

    val result = YTsaurusOperationManager.applicationFiles(conf, identity)

    result should contain theSameElementsAs
      Seq(ApplicationFile("//path/to/my/super/app.py"), ApplicationFile("//path/to/my/super/lib.zip"))
  }

  test("Generate application files for python spark-submit in client mode") {
    val conf = new SparkConf()
    conf.set(FILES, Seq("yt:/path/to/my/super/lib.zip"))
    conf.set(SUBMIT_PYTHON_FILES, Seq("/tmp/spark-164a106b-cc57-4bb6-b30f-e67b7bbb8d8a/lib.zip"))
    conf.set(SPARK_PRIMARY_RESOURCE, "yt:///path/to/my/super/app.py")

    val result = YTsaurusOperationManager.applicationFiles(conf, identity)

    result should contain theSameElementsAs
      Seq(ApplicationFile("//path/to/my/super/app.py"), ApplicationFile("//path/to/my/super/lib.zip"))
  }

  test("Generate application files for java spark-submit") {
    val conf = new SparkConf()
    conf.set(JARS, Seq("yt:/path/to/my/super/lib.jar", "yt:///path/to/my/super/app.jar"))
    conf.set(SPARK_PRIMARY_RESOURCE, "yt:///path/to/my/super/app.jar")

    val result = YTsaurusOperationManager.applicationFiles(conf, identity)

    result should contain theSameElementsAs
      Seq(ApplicationFile("//path/to/my/super/lib.jar"), ApplicationFile("//path/to/my/super/app.jar"))
  }

  test("Generate application files for archives") {
    val conf = new SparkConf()
    conf.set(ARCHIVES, Seq("yt:/path/lib.tar.gz#unpacked", "yt:///path/lib2.zip"))
    conf.set(SUBMIT_PYTHON_FILES, Seq("yt:/path/to/lib.py#dep.py"))
    conf.set(SPARK_PRIMARY_RESOURCE, SparkLauncher.NO_RESOURCE)

    val result = YTsaurusOperationManager.applicationFiles(conf, identity)

    result should contain theSameElementsAs
      Seq(ApplicationFile("//path/lib.tar.gz", Some("unpacked"), isArchive = true),
        ApplicationFile("//path/lib2.zip", isArchive = true), ApplicationFile("//path/to/lib.py", Some("dep.py")))
  }

  test("Generate application files for spark-shell") {
    val conf = new SparkConf()
    conf.set(SPARK_PRIMARY_RESOURCE, "spark-shell")

    val result = YTsaurusOperationManager.applicationFiles(conf, identity)

    result shouldBe empty
  }

  test("Generate application files when using local files that must be uploaded") {
    val conf = new SparkConf()
    conf.set(SUBMIT_PYTHON_FILES, Seq("dep.py"))
    conf.set(SPARK_PRIMARY_RESOURCE, "my-job.py")
    val uploader = (path: String) => s"uploaded-$path"

    val result = YTsaurusOperationManager.applicationFiles(conf, uploader)

    result should contain theSameElementsAs Seq(
      ApplicationFile("uploaded-dep.py", Some("dep.py"), originName = Some("dep.py")),
      ApplicationFile("uploaded-my-job.py", Some("my-job.py"), originName = Some("my-job.py"))
    )
  }

  test("Test layer_paths override") {
    val conf = new SparkConf()
    conf.set(SPARK_PRIMARY_RESOURCE, "spark-shell")
    conf.set(YTSAURUS_PORTO_LAYER_PATHS, "//path/to/layers/1,//path/to/layers/2")

    val result = YTsaurusOperationManager.getLayerPaths(conf, YTree.mapBuilder().buildMap(), "spark.tgz")
      .asList().asScala.map(x => x.stringValue())

    result should contain theSameElementsAs Seq("//path/to/layers/1", "//path/to/layers/2")
  }

  test("Test layer_paths override + extra layers") {
    val conf = new SparkConf()
    conf.set(SPARK_PRIMARY_RESOURCE, "spark-shell")
    val releaseConfig: YTreeMapNode = YTree.mapBuilder()
      .key("layer_paths").beginList().value("//path/to/default_layers/1").value("//path/to/default_layers/2").endList()
      .buildMap()
    conf.set(YTSAURUS_PORTO_LAYER_PATHS, "//path/to/layers/1,//path/to/layers/2")
    conf.set(YTSAURUS_EXTRA_PORTO_LAYER_PATHS, "//path/to/extra_layers/3,//path/to/extra_layers/4")

    val result = YTsaurusOperationManager.getLayerPaths(conf, releaseConfig, "spark.tgz").asList().asScala.map(x => x.stringValue())

    result should contain theSameElementsAs Seq(
      "//path/to/extra_layers/3",
      "//path/to/extra_layers/4",
      "//path/to/layers/1",
      "//path/to/layers/2",
    )
  }

  test("Test layer_paths only by default & extra layers") {
    val conf = new SparkConf()
    conf.set(SPARK_PRIMARY_RESOURCE, "spark-shell")
    conf.set(YTSAURUS_EXTRA_PORTO_LAYER_PATHS, "//path/to/extra_layers/3,//path/to/extra_layers/4")
    val releaseConfig: YTreeMapNode = YTree.mapBuilder()
      .key("layer_paths").beginList().value("//path/to/default_layers/1").value("//path/to/default_layers/2").endList()
      .buildMap()

    val result = YTsaurusOperationManager.getLayerPaths(conf, releaseConfig, "spark.tgz").asList().asScala.map(x => x.stringValue())

    result should contain theSameElementsAs Seq(
      "//path/to/extra_layers/3",
      "//path/to/extra_layers/4",
      "//path/to/default_layers/1",
      "//path/to/default_layers/2",
    )
  }

  test("Test layer_paths and file_paths for enables squashfs") {
    val conf = new SparkConf()
    conf.set(YTSAURUS_SQUASHFS_ENABLED, true)

    val releaseConfig: YTreeMapNode = YTree.mapBuilder()
      .key("spark_yt_base_path").value("//base/path")
      .key("layer_paths").beginList().value("//path/to/default_layers/1").value("//path/to/default_layers/2").endList()
      .key("squashfs_layer_paths").beginList().value("//path/to/squashfs_layers/1").value("//path/to/squashfs_layers/2").endList()
      .buildMap()

    val result = YTsaurusOperationManager.getLayerPaths(conf, releaseConfig, "//path/to/spark.squashfs").asList().asScala.map(x => x.stringValue())

    result should contain theSameElementsAs Seq(
      "//base/path/spyt-package.squashfs",
      "//path/to/spark.squashfs",
      "//path/to/squashfs_layers/1",
      "//path/to/squashfs_layers/2",
    )
  }

  test("Generate empty annotations for driver ans executors") {
    val conf = createBaseSparkConf()
    val emptyStructure = YTree.mapBuilder().buildMap()
    SpecificationUtils.getAnnotationsAsYTreeMapNode(conf, DRIVER_TASK) shouldBe emptyStructure
    SpecificationUtils.getAnnotationsAsYTreeMapNode(conf, EXECUTOR_TASK) shouldBe emptyStructure
  }

  test("Merge 2 ways of passing annotations") {
    val conf = createBaseSparkConf()
      .set(SPYT_ANNOTATIONS + ".key1" + ".n1", "123")
      .set(SPYT_ANNOTATIONS + ".key1" + ".n2", "common_annotation_n2")
      .set(SPYT_DRIVER_ANNOTATIONS + ".key2", "driver_annotation,driver_annotation_2")
      .set(SPYT_EXECUTORS_ANNOTATIONS + ".key3", "true")
      .set(SPYT_EXECUTORS_ANNOTATIONS + ".key4", "executors_annotation_2")
      .set("spark.ytsaurus.driver.operation.parameters", "{smth={qwerty=123};annotations={key1={n3=456; n4=common_driver_annotation_n4};" +
        "key2=[driver_annotation_3; driver_annotation_4]; key5=value_5}}")
      .set("spark.ytsaurus.executor.operation.parameters", "{annotations={key3=%false;key10=%true}}")

    val driverAnnotationsYtree = SpecificationUtils.getAnnotationsAsYTreeMapNode(conf, DRIVER_TASK)
    driverAnnotationsYtree shouldBe YTree.mapBuilder()
      .key("key1").value(
        YTree.mapBuilder()
          .key("n1").value(123)
          .key("n2").value("common_annotation_n2")
          .key("n3").value(456)
          .key("n4").value("common_driver_annotation_n4")
          .buildMap()
      )
      .key("key2").value(
        YTree.listBuilder()
          .value(YTree.stringNode("driver_annotation"))
          .value(YTree.stringNode("driver_annotation_2"))
          .value(YTree.stringNode("driver_annotation_3"))
          .value(YTree.stringNode("driver_annotation_4"))
          .buildList()
      )
      .key("key5").value("value_5")
      .buildMap()

    val executorAnnotationsYtree = SpecificationUtils.getAnnotationsAsYTreeMapNode(conf, EXECUTOR_TASK)
    executorAnnotationsYtree shouldBe YTree.mapBuilder()
      .key("key1").value(
        YTree.mapBuilder()
          .key("n1").value(123)
          .key("n2").value("common_annotation_n2")
          .buildMap()
      )
      .key("key3").value(true)
      .key("key4").value("executors_annotation_2")
      .key("key10").value(true)
      .buildMap()
  }

  test("Generate executor task specification with additional parameters") {
    val conf = testSparkConf.clone()
    conf.set("spark.ytsaurus.executor.task.parameters", "{ disk_request={ disk_space=536870912000 } }")

    val execOpParams = opManagerStub.executorParams(conf, "appId", testResourceProfile, 5)
    val result = execOpParams.taskSpec.prepare(YTree.builder(), null, null).build().asMap()
    result.containsKey("disk_request") shouldBe true
    result.get("disk_request").asMap().get("disk_space").longValue() shouldBe 536870912000L
    result.get("command").stringValue() shouldEqual expectedExecutorCommand
  }

  test("Additional task parameters should not override base task parameters") {
    val conf = testSparkConf.clone()
    conf.set(
      "spark.ytsaurus.executor.task.parameters",
      """{ command="/some/malicious/command"; disk_request={ disk_space=536870912000 } }"""
    )

    val execOpParams = opManagerStub.executorParams(conf, "appId", testResourceProfile, 5)
    val result = execOpParams.taskSpec.prepare(YTree.builder(), null, null).build().asMap()
    result.containsKey("disk_request") shouldBe true
    result.get("disk_request").asMap().get("disk_space").longValue() shouldBe 536870912000L
    result.get("command").stringValue() shouldEqual expectedExecutorCommand
  }

  test("Docker image is optional in driver and executor task specs") {
    val conf = createBaseSparkConf()
    val image = "registry.example.org/spark:custom"

    def taskSpecs = {
      val driver = opManagerStub.driverParams(conf, baseDriverArgs)
      val executor = opManagerStub.executorParams(conf, "appId", testResourceProfile, 5)
      Seq(driver, executor).map(_.taskSpec.prepare(YTree.builder(), null, null).build().asMap())
    }

    taskSpecs.foreach(_.containsKey("docker_image") shouldBe false)

    conf.set("spark.ytsaurus.docker.image", image)
    taskSpecs.foreach(_.get("docker_image") shouldBe YTree.stringNode(image))
  }

  test("Read Docker credentials for submission and inherit them from the driver secure vault") {
    val auth = """{username="registry-user";password="registry-password"}"""
    val expected = YTreeTextSerializer.deserialize(auth)
    val vault = s"{YT_TOKEN=testToken;docker_auth=$auth}"

    YTsaurusOperationManager.getDockerAuth(Map("SPYT_DOCKER_AUTH" -> auth)) shouldBe Some(expected)
    YTsaurusOperationManager.getDockerAuth(Map("YT_SECURE_VAULT" -> vault)) shouldBe Some(expected)
    YTsaurusOperationManager.getDockerAuth(Map("YT_SECURE_VAULT" -> "{YT_TOKEN=testToken}")) shouldBe None
  }

  test("Mark driver and executor operations as Spark with Task Proxy enabled and metrics disabled") {
    val conf = createBaseSparkConf()
      .set(YTSAURUS_METRICS_ENABLED, false)
      .set(TASK_PROXY_BASE_DOMAIN, "proxy.example.test")
    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    val driverSpec = opManagerStub.createSpec(conf, DRIVER_TASK, driverParams)
    val annotations = driverSpec.getAdditionalSpecParameters.get("annotations").asMap()
    annotations.get("is_spark") shouldBe YTree.booleanNode(true)
    annotations.get("task_proxy").mapNode().getBool("enabled") shouldBe true

    val executorParams = opManagerStub.executorParams(conf, "appId", testResourceProfile, 5)
    val executorSpec = opManagerStub.createSpec(conf, EXECUTOR_TASK, executorParams)
    executorSpec.getAdditionalSpecParameters.get("annotations").asMap().get("is_spark") shouldBe YTree.booleanNode(true)
  }

  test("It should be possible to set secure vault") {
    val conf = createBaseSparkConf()
      .set("spark.ytsaurus.executor.operation.parameters", "{secure_vault={docker_auth=docker_auth}}")

    val execOpParams = opManagerStub.executorParams(conf, "appId", testResourceProfile, 5)
    opManagerStub.createSpec(conf, "executor", execOpParams).getAdditionalSpecParameters.get("secure_vault").asMap() shouldBe Map(
      "YT_TOKEN" -> YTree.stringNode("testToken"),
      "docker_auth" -> YTree.stringNode("docker_auth"),
    ).asJava
  }

  test("It should be possible to set driver operation alias"){
    val conf = createBaseSparkConf()
      .set(Config.YTSAURUS_SPARK_DRIVER_OPERATION_ALIAS, "test_alias")

    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    opManagerStub.createSpec(conf, "driver", driverParams).getAdditionalSpecParameters.get("alias") shouldBe(
      YTree.stringNode("test_alias"))
  }

  test("It should be possible to set driver operation alias through special parameter"){
    val conf = createBaseSparkConf()
      .set("spark.ytsaurus.driver.operation.alias", "test_alias")
      .set("spark.ytsaurus.driver.operation.parameters", "{alias=wrong_alias}")

    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    opManagerStub.createSpec(conf, "driver", driverParams).getAdditionalSpecParameters.get("alias") shouldBe(
      YTree.stringNode("test_alias"))
  }

  test("Pass the Monium project and TVM client ID to Unified Agent") {
    val project = "test-project"
    val clientId = "12345"
    val conf = createBaseSparkConf()
      .set(YTSAURUS_LOGS_EXPORT_ENABLED, true)
      .set(YTSAURUS_MONIUM_PROJECT, project)
      .set(YTSAURUS_MONIUM_TVM_CLIENT_ID, clientId)
      .set("spark.ytsaurus.driver.operation.parameters", s"{secure_vault={$TVM_LOGS_KEY=test-secret}}")
    val driver = opManagerStub.driverParams(conf, baseDriverArgs)
    opManagerStub.createSpec(conf, DRIVER_TASK, driver)
    val env = driver.taskSpec.prepare(YTree.builder(), null, null).build().mapNode().getMap("environment")

    env.getString("SPYT_MONIUM_PROJECT") shouldBe project
    env.getString("SPYT_MONIUM_TVM_CLIENT_ID") shouldBe clientId
    env.getString("ENABLE_MONIUM_LOGS_EXPORT") shouldBe "true"
  }

  test("Executors inherit the driver's TVM secret only when log export is enabled") {
    val driverSecret = "driver-secret"
    val driverVaultEnv = Map("YT_SECURE_VAULT_tvm_logs" -> driverSecret, "YT_SECURE_VAULT_other" -> "other")
    val baseVault = Map("YT_TOKEN" -> YTree.stringNode("testToken"))
    val cases = Table(
      ("logsEnabled", "expectedVault"),
      (false, baseVault),
      (true, baseVault + (TVM_LOGS_KEY -> YTree.stringNode(driverSecret)))
    )

    forAll(cases) { (logsEnabled, expectedVault) =>
      val manager = YTsaurusOperationManagerStub()
      val conf = createBaseSparkConf()
      if (logsEnabled) {
        conf.set(YTSAURUS_LOGS_EXPORT_ENABLED, true).set(YTSAURUS_MONIUM_TVM_CLIENT_ID, "12345")
      }
      val executor = manager.executorParams(conf, "appId", testResourceProfile, 1)
      val spec = manager.createSpec(conf, EXECUTOR_TASK, executor, driverVaultEnv)
      spec.getAdditionalSpecParameters.get("secure_vault").asMap() shouldBe expectedVault.asJava

      val task = executor.taskSpec.prepare(YTree.builder(), null, null).build().mapNode()
      val env = task.getMap("environment")
      env.getStringO("ENABLE_MONIUM_LOGS_EXPORT").orElse("false") shouldBe logsEnabled.toString
      task.toString should not include driverSecret
    }
  }

  test("TVM log export requires a client ID even with an explicit secret") {
    val conf = createBaseSparkConf()
      .set(YTSAURUS_LOGS_EXPORT_ENABLED, true)
      .set("spark.ytsaurus.executor.operation.parameters", s"{secure_vault={$TVM_LOGS_KEY=test-secret}}")
    val executor = opManagerStub.executorParams(conf, "appId", testResourceProfile, 1)
    val error = intercept[IllegalArgumentException] {
      opManagerStub.createSpec(conf, EXECUTOR_TASK, executor)
    }
    error.getMessage should include (YTSAURUS_MONIUM_TVM_CLIENT_ID.key)
  }

  test("SPARK_USER environment variable should be set in a driver task spec") {
    val conf = createBaseSparkConf()
      .set("spark.hadoop.yt.user", "test-yt-user")

    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    val taskSpec = driverParams.taskSpec.prepare(YTree.builder(), null, null).build().asMap()
    taskSpec.get("environment").asMap().get("SPARK_USER") shouldBe YTree.stringNode("test-yt-user")
  }

  test("It should be possible to set executor secure vault docker_auth") {
    val conf = createBaseSparkConf()
      .set("spark.ytsaurus.executor.task.parameters", """{secure_vault={docker_auth={username="user";password="pass"}}}""")

    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    val command = getCommandFromTaskSpec(driverParams.taskSpec)
    command should include(""" '-Dspark.ytsaurus.executor.task.parameters={secure_vault={docker_auth={username="user";password="pass"}}}' """)
  }

  test("It should not be possible to inject shell") {
    val conf = createBaseSparkConf()
      .set("spark.ytsaurus.executor.task.parameters", """{foo="$(exit 1)"}""")

    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    val command = getCommandFromTaskSpec(driverParams.taskSpec)
    command should include(""" '-Dspark.ytsaurus.executor.task.parameters={foo="$(exit 1)"}' """)
  }

  test("It should hide secret parameters from driver command and put it to secure vault") {
    val conf = createBaseSparkConf()
      .set("spark.redaction.regex", "(?i)secret|password|token")
      .set("spark.some.secret.key", "aKeyToHide")
      .set("spark.some.password", "p@ssw0rd")
      .set("spark.external.service.token", "t0k3n")

    val driverParams = opManagerStub.driverParams(conf, baseDriverArgs)
    val driverCommand = getCommandFromTaskSpec(driverParams.taskSpec)
    driverCommand should not include "-Dspark.some.secret.key"
    driverCommand should not include "-Dspark.some.password"
    driverCommand should not include "-Dspark.external.service.token"
    driverCommand should include("-Dspark.app.name")

    driverParams.secrets should contain theSameElementsAs Seq(
      "SPARK_SOME_SECRET_KEY" -> "aKeyToHide",
      "SPARK_SOME_PASSWORD" -> "p@ssw0rd",
      "SPARK_EXTERNAL_SERVICE_TOKEN" -> "t0k3n"
    )

    val driverOperationSpec = opManagerStub.createSpec(conf, "driver", driverParams)
    val secureVault = driverOperationSpec.getAdditionalSpecParameters.get("secure_vault").asMap()
    secureVault.get("SPARK_SOME_SECRET_KEY").stringValue() shouldEqual "aKeyToHide"
    secureVault.get("SPARK_SOME_PASSWORD").stringValue() shouldEqual "p@ssw0rd"
    secureVault.get("SPARK_EXTERNAL_SERVICE_TOKEN").stringValue() shouldEqual "t0k3n"
  }

  test("rewriteFileConfigs rewrites local files and aliases to ./downloadName, leaving yt:/ and temp paths untouched") {
    val conf = new SparkConf()
    val tmpJar = s"${System.getProperty("java.io.tmpdir")}/spark/some-uuid/cached.jar"
    conf.set(JARS, Seq("file:/home/user/lib.jar", "yt:/path/to/cached.jar", tmpJar))
    conf.set(FILES, Seq("data.json", "file:/home/user/conf.json#alias.json"))
    conf.set(SUBMIT_PYTHON_FILES, Seq("dep.py", "yt:///path/to/util.py#renamed.py"))
    conf.set(ARCHIVES, Seq("file:/home/user/deps.tar#arc", "data.zip", "yt:/path/to/cached.tgz#u"))

    YTsaurusOperationManager.rewriteFileConfigs(conf)

    conf.get(JARS) shouldBe Seq("./lib.jar", "yt:/path/to/cached.jar", tmpJar)
    conf.get(FILES) shouldBe Seq("./data.json", "./alias.json")
    conf.get(SUBMIT_PYTHON_FILES) shouldBe Seq("./dep.py", "yt:///path/to/util.py#renamed.py")
    conf.get(ARCHIVES) shouldBe Seq("./arc-arc-dep.tar#arc", "./data.zip-arc-dep.zip#data.zip", "yt:/path/to/cached.tgz#u")
  }

  test("rewriteFileConfigs is a no-op when file configs are unset") {
    val conf = new SparkConf()

    YTsaurusOperationManager.rewriteFileConfigs(conf)

    conf.get(JARS) shouldBe Seq.empty
    conf.get(FILES) shouldBe Seq.empty
    conf.get(SUBMIT_PYTHON_FILES) shouldBe Seq.empty
  }

  test("Executor task spec should pass the application id to executors as an executor attribute") {
    val execOpParams = opManagerStub.executorParams(createBaseSparkConf(), "appId", testResourceProfile, 1)
    val taskSpec = execOpParams.taskSpec.prepare(YTree.builder(), null, null).build().asMap()
    taskSpec.get("environment").asMap().get(EXECUTOR_APP_ID_ENV) shouldBe YTree.stringNode("appId")
  }
}
