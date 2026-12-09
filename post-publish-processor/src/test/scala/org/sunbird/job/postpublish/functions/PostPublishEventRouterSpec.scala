package org.sunbird.job.postpublish.functions

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.mockito.ArgumentMatchers.{any, anyString}
import org.mockito.Mockito.{never, verify, when}
import org.scalatest.{FlatSpec, Matchers}
import org.scalatestplus.mockito.MockitoSugar
import org.sunbird.job.Metrics
import org.sunbird.job.postpublish.domain.Event
import org.sunbird.job.postpublish.task.PostPublishProcessorConfig
import org.sunbird.job.util.{CassandraUtil, HTTPResponse, HttpUtil, JSONUtil, Neo4JUtil}

import java.util
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

class PostPublishEventRouterSpec extends FlatSpec with Matchers with MockitoSugar {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())

  private def activityEnabledConfig(): PostPublishProcessorConfig =
    new PostPublishProcessorConfig(ConfigFactory.parseString("activity.batch.creation.enabled = true").withFallback(testConf))

  private def event(): Event = new Event(JSONUtil.deserialize[java.util.Map[String, Any]](
    """{"eid":"BE_JOB_REQUEST","edata":{"action":"post-publish-process","identifier":"do_cf_1","mimeType":"application/vnd.ekstep.content-collection"}}"""), 0, 0L)

  private def contentMetadata(primaryCategory: String, batches: Option[String] = None): util.Map[String, AnyRef] = {
    val m = new util.HashMap[String, AnyRef]()
    m.put("identifier", "do_cf_1")
    m.put("name", "Competency Framework Activity")
    m.put("primaryCategory", primaryCategory)
    m.put("contentType", "CourseUnit")
    m.put("channel", "channel_1")
    batches.foreach(b => m.put("batches", b))
    m
  }

  private def router(config: PostPublishProcessorConfig, metadata: util.Map[String, AnyRef]): PostPublishEventRouter = {
    val httpUtil = mock[HttpUtil]
    // Shallow copy search returns no contents
    when(httpUtil.post(anyString(), anyString(), any())).thenReturn(HTTPResponse(200, """{"result":{"content":[]}}"""))
    val neo4j = mock[Neo4JUtil]
    when(neo4j.getNodeProperties("do_cf_1")).thenReturn(metadata)
    new PostPublishEventRouter(config, httpUtil, neo4j, mock[CassandraUtil])
  }

  private def metricsFor(r: PostPublishEventRouter): Metrics = {
    val map = new ConcurrentHashMap[String, AtomicLong]()
    r.metricsList().foreach(name => map.put(name, new AtomicLong(0L)))
    Metrics(map)
  }

  "PostPublishEventRouter activity routing" should "send an eligible content without batches to the activity batch output when enabled" in {
    val config = activityEnabledConfig()
    val r = router(config, contentMetadata("Competency Framework"))
    val context = mock[ProcessFunction[Event, String]#Context]

    r.processElement(event(), context, metricsFor(r))

    verify(context).output(eqTag(config.activityBatchCreateOutTag), any[java.util.Map[String, AnyRef]]())
  }

  it should "not route anything to the activity batch output when the feature flag is disabled" in {
    val config = new PostPublishProcessorConfig(testConf)
    val r = router(config, contentMetadata("Competency Framework"))
    val context = mock[ProcessFunction[Event, String]#Context]

    r.processElement(event(), context, metricsFor(r))

    verify(context, never()).output(eqTag(config.activityBatchCreateOutTag), any[java.util.Map[String, AnyRef]]())
  }

  it should "not route content that already has a batch to the activity batch output" in {
    val config = activityEnabledConfig()
    val r = router(config, contentMetadata("Competency Framework", Some("""[{"batchId":"b1"}]""")))
    val context = mock[ProcessFunction[Event, String]#Context]

    r.processElement(event(), context, metricsFor(r))

    verify(context, never()).output(eqTag(config.activityBatchCreateOutTag), any[java.util.Map[String, AnyRef]]())
  }

  it should "not route ineligible primary categories to the activity batch output" in {
    val config = activityEnabledConfig()
    val r = router(config, contentMetadata("Course"))
    val context = mock[ProcessFunction[Event, String]#Context]

    r.processElement(event(), context, metricsFor(r))

    verify(context, never()).output(eqTag(config.activityBatchCreateOutTag), any[java.util.Map[String, AnyRef]]())
  }

  private def eqTag(tag: org.apache.flink.streaming.api.scala.OutputTag[java.util.Map[String, AnyRef]]) =
    org.mockito.ArgumentMatchers.eq(tag)
}
