package org.apache.spark.deploy.ytsaurus

import org.apache.spark.SparkConf
import org.apache.spark.deploy.ytsaurus.Config.TASK_PROXY_BASE_DOMAIN
import org.apache.spark.scheduler.cluster.ytsaurus.YTsaurusOperationManager.driverTaskProxyPath
import tech.ytsaurus.spyt.logging.Logging
import org.apache.spark.util._

/**
 * Almost copy of org.apache.spark.deploy.worker.DriverWrapper
 */
object DriverWrapper extends Logging {
  def main(args: Array[String]): Unit = {
    args.toList match {
      case mainClass :: extraArgs =>
        val conf = new SparkConf()
        for {
          operationId <- sys.env.get("YT_OPERATION_ID") if conf.contains(TASK_PROXY_BASE_DOMAIN)
          port <- sys.env.get("YT_PORT_0")
        } {
          sys.props("spark.ui.port") = port
          sys.props("spark.ui.proxyBase") = driverTaskProxyPath(conf, operationId)
        }

        val currentLoader = Thread.currentThread.getContextClassLoader
        val loader = new MutableURLClassLoader(Array(), currentLoader) // Mutable classloader instead of system
        Thread.currentThread.setContextClassLoader(loader)

        val clazz = Utils.classForName(mainClass)
        val mainMethod = clazz.getMethod("main", classOf[Array[String]])
        mainMethod.invoke(null, extraArgs.toArray[String])
      case _ =>
        System.err.println("Usage: DriverWrapper <driverMainClass> [options]")
        System.exit(-1)
    }
  }
}
