package tech.ytsaurus.spyt.wrapper.operation

import tech.ytsaurus.client.CompoundClient
import tech.ytsaurus.client.request.{GetOperation, UpdateOperationParameters}
import tech.ytsaurus.core.GUID
import tech.ytsaurus.ysontree.{YTree, YTreeMapNode}

import java.util.concurrent.CompletableFuture

trait YtOperationUtils {
  def fetchBriefProgress(operationId: GUID)
                      (implicit yt: CompoundClient): Option[BriefProgress] = {
    val request = GetOperation.builder().setOperationId(operationId).build()
    val opSpec = yt.getOperation(request).join()
    BriefProgress.fromOperationSpec(opSpec)
  }

  def updateOperationDescription(
    operationId: GUID,
    description: Map[String, String]
  )(implicit yt: CompoundClient): CompletableFuture[Void] = {
    val ysonDescription = YTree.mapBuilder()
    description.foreach { case (key, value) => ysonDescription.key(key).value(value) }
    updateOperationDescription(operationId, ysonDescription.buildMap())
  }

  def updateOperationDescriptionUrl(
    operationId: GUID,
    label: String,
    url: String)(implicit yt: CompoundClient): CompletableFuture[Void] = {
    val description = YTree.mapBuilder()
      .key(label).beginAttributes().key("_type_tag").value("url").endAttributes().value(url)
      .buildMap()
    updateOperationDescription(operationId, description)
  }

  private def updateOperationDescription(
    operationId: GUID,
    description: YTreeMapNode)(implicit yt: CompoundClient): CompletableFuture[Void] = {
    val annotations = YTree.mapBuilder().key("description").value(description).buildMap()
    val request = UpdateOperationParameters.builder().setOperationId(operationId).setAnnotations(annotations).build()
    yt.updateOperationParameters(request)
  }
}
