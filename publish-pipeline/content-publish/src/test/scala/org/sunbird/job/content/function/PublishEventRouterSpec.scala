package org.sunbird.job.content.function

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.mockito.ArgumentMatchers.{any, eq => eqTo}
import org.mockito.Mockito.{never, verify}
import org.scalatest.{FlatSpec, Matchers}
import org.scalatestplus.mockito.MockitoSugar
import org.sunbird.job.Metrics
import org.sunbird.job.content.publish.domain.Event
import org.sunbird.job.content.task.ContentPublishConfig
import org.sunbird.job.util.JSONUtil

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

class PublishEventRouterSpec extends FlatSpec with Matchers with MockitoSugar {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())
  private val config: ContentPublishConfig = new ContentPublishConfig(testConf)
  private val router = new PublishEventRouter(config)

  private def event(action: String, objectType: String = "Content", mimeType: String = "application/vnd.ekstep.ecml-archive"): Event =
    new Event(JSONUtil.deserialize[java.util.Map[String, Any]](
      s"""{"eid":"BE_JOB_REQUEST","edata":{"action":"$action","metadata":{"identifier":"do_1","objectType":"$objectType","mimeType":"$mimeType"}}}"""), 0, 0L)

  private def metrics(): Metrics = {
    val map = new ConcurrentHashMap[String, AtomicLong]()
    router.metricsList().foreach(name => map.put(name, new AtomicLong(0L)))
    Metrics(map)
  }

  "PublishEventRouter" should "route a Content publish action to the content publish output" in {
    val ev = event("publish")
    val context = mock[ProcessFunction[Event, String]#Context]
    router.processElement(ev, context, metrics())
    verify(context).output(config.contentPublishOutTag, ev)
  }

  it should "route a Content refresh-body action to the refresh-body output" in {
    val ev = event("refresh-body")
    val context = mock[ProcessFunction[Event, String]#Context]
    router.processElement(ev, context, metrics())
    verify(context).output(config.refreshBodyOutTag, ev)
    verify(context, never()).output(eqTo(config.contentPublishOutTag), any[Event]())
  }

  it should "route a ContentImage refresh-body action to the refresh-body output" in {
    val ev = event("refresh-body", objectType = "ContentImage")
    val context = mock[ProcessFunction[Event, String]#Context]
    router.processElement(ev, context, metrics())
    verify(context).output(config.refreshBodyOutTag, ev)
  }

  it should "route Collection events to the collection publish output regardless of action" in {
    val ev = event("publish", objectType = "Collection", mimeType = "application/vnd.ekstep.content-collection")
    val context = mock[ProcessFunction[Event, String]#Context]
    router.processElement(ev, context, metrics())
    verify(context).output(config.collectionPublishOutTag, ev)
  }

  it should "skip an unknown action on Content and count it" in {
    val ev = event("update")
    val context = mock[ProcessFunction[Event, String]#Context]
    val m = metrics()
    router.processElement(ev, context, m)
    verify(context, never()).output(any[org.apache.flink.streaming.api.scala.OutputTag[Event]](), any[Event]())
    m.get(config.skippedEventCount) shouldBe 1L
    m.get(config.totalEventsCount) shouldBe 1L
  }

  it should "skip refresh-body events for unsupported mime types" in {
    val ev = event("refresh-body", mimeType = "application/pdf-unsupported")
    val context = mock[ProcessFunction[Event, String]#Context]
    val m = metrics()
    router.processElement(ev, context, m)
    verify(context, never()).output(any[org.apache.flink.streaming.api.scala.OutputTag[Event]](), any[Event]())
    m.get(config.skippedEventCount) shouldBe 1L
  }
}
