package org.sunbird.job.content.function

import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.slf4j.LoggerFactory
import org.sunbird.job.content.publish.domain.Event
import org.sunbird.job.content.publish.helpers.RefreshBodyHelper
import org.sunbird.job.content.task.ContentPublishConfig
import org.sunbird.job.helper.FailedEventHelper
import org.sunbird.job.util._
import org.sunbird.job.{BaseProcessFunction, Metrics}

class RefreshBodyFunction(config: ContentPublishConfig, httpUtil: HttpUtil,
                          @transient var cassandraUtil: CassandraUtil = null,
                          @transient var helper: RefreshBodyHelper = null)
  extends BaseProcessFunction[Event, String](config) with FailedEventHelper {

  private[this] val logger = LoggerFactory.getLogger(classOf[RefreshBodyFunction])

  override def open(parameters: Configuration): Unit = {
    super.open(parameters)
    if (cassandraUtil == null) cassandraUtil = new CassandraUtil(config.cassandraHost, config.cassandraPort, config)
    if (helper == null) helper = new RefreshBodyHelper(config, httpUtil, cassandraUtil)
  }

  override def close(): Unit = {
    try {
      if (cassandraUtil != null) cassandraUtil.close()
    } catch {
      case _: Exception => // ignore
    }
    super.close()
  }

  override def metricsList(): List[String] = {
    List(config.skippedEventCount, config.totalEventsCount)
  }

  override def processElement(event: Event, context: ProcessFunction[Event, String]#Context, metrics: Metrics): Unit = {
    logger.info(s"RefreshBodyFunction :: Received event for identifier=${event.identifier}, action=${event.action}")
    try {
      val contentMeta = helper.getContentMetaData(event.identifier)

      val multiplier = helper.parseDifficultyMultiplier(contentMeta, config.difficultyMultiplier)
      val difficultyRate = helper.parseDifficultyRate(contentMeta)
      logger.info(s"RefreshBodyFunction :: identifier=${event.identifier}, multiplier=$multiplier, difficultyRate=$difficultyRate")

      if (difficultyRate.isEmpty || multiplier <= 0) {
        logger.info(s"RefreshBodyFunction :: invalid configuration for identifier=${event.identifier}, difficultyRate=$difficultyRate, multiplier=$multiplier — skipping")
        metrics.incCounter(config.skippedEventCount)
        return
      }

      val pools = helper.fetchPoolsPerOE(difficultyRate, multiplier)

      if (!helper.validatePools(pools, difficultyRate, multiplier, event.identifier)) {
        logger.info(s"RefreshBodyFunction :: validation failed for identifier=${event.identifier} — skipping")
        metrics.incCounter(config.skippedEventCount)
        return
      }

      val allIds = pools.values.flatten.toList.distinct
      logger.info(s"RefreshBodyFunction :: identifier=${event.identifier}, totalSelectedIds=${allIds.size}, cellsProcessed=${pools.size}")

      val items = if (allIds.isEmpty) List.empty[Map[String, AnyRef]] else helper.getItemsByIdentifiers(allIds)
      val updatedBody = helper.buildUpdatedBody(contentMeta, items)
      helper.updateContentBody(event.identifier, updatedBody)
      context.output(config.refreshBodySuccessOutTag, event.getJson())
      metrics.incCounter(config.totalEventsCount)
    } catch {
      case e: Exception =>
        logger.error(s"RefreshBodyFunction :: processElement :: Exception for identifier=${event.identifier}, pushing to failed events", e)
        context.output(config.failedEventOutTag, getFailedEvent(event.jobName, event.getMap(), e))
    }
  }
}
