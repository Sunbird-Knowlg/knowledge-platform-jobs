package org.sunbird.job.content.function

import com.typesafe.config.{Config, ConfigFactory}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyString, eq => eqTo}
import org.mockito.Mockito.{never, verify, when}
import org.scalatest.{FlatSpec, Matchers}
import org.scalatestplus.mockito.MockitoSugar
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.sunbird.job.content.publish.domain.Event
import org.sunbird.job.content.publish.helpers.RefreshBodyHelper
import org.sunbird.job.content.task.ContentPublishConfig
import org.sunbird.job.util.{CassandraUtil, HttpUtil, JSONUtil}
import org.sunbird.job.Metrics

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

class RefreshBodyFunctionSpec extends FlatSpec with Matchers with MockitoSugar {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())
  private val config: ContentPublishConfig = new ContentPublishConfig(testConf)

  private val identifier = "do_level_exam"
  private val contentMeta: Map[String, AnyRef] = Map(
    "name" -> "Level Exam",
    "difficultyRate" -> """{"oe1":{"easy":1}}"""
  )
  private val pools: Map[(String, String), List[String]] = Map(("oe1", "easy") -> List("do_item_1"))
  private val difficultyRate: Map[String, Map[String, Int]] = Map("oe1" -> Map("easy" -> 1))
  private val items: List[Map[String, AnyRef]] = List(Map[String, AnyRef]("identifier" -> "do_item_1"))

  private def event(): Event = new Event(JSONUtil.deserialize[java.util.Map[String, Any]](
    s"""{"eid":"BE_JOB_REQUEST","edata":{"action":"refresh-body","metadata":{"identifier":"$identifier","objectType":"Content","mimeType":"application/vnd.ekstep.ecml-archive"}}}"""), 0, 0L)

  private def metricsFor(names: List[String]): Metrics = {
    val map = new ConcurrentHashMap[String, AtomicLong]()
    names.foreach(name => map.put(name, new AtomicLong(0L)))
    Metrics(map)
  }

  private def newFunction(helper: RefreshBodyHelper): RefreshBodyFunction =
    new RefreshBodyFunction(config, mock[HttpUtil], mock[CassandraUtil], helper)

  private def stubHappyPath(helper: RefreshBodyHelper): Unit = {
    when(helper.getContentMetaData(identifier)).thenReturn(contentMeta)
    when(helper.parseDifficultyMultiplier(contentMeta, config.difficultyMultiplier)).thenReturn(1)
    when(helper.parseDifficultyRate(contentMeta)).thenReturn(difficultyRate)
    when(helper.fetchPoolsPerOE(difficultyRate, 1)).thenReturn(pools)
    when(helper.validatePools(pools, difficultyRate, 1, identifier)).thenReturn(true)
    when(helper.getItemsByIdentifiers(List("do_item_1"))).thenReturn(items)
    when(helper.buildUpdatedBody(contentMeta, items)).thenReturn("<ecml-body/>")
  }

  "RefreshBodyFunction.processElement" should "write the rebuilt body and emit the event to the refresh-body success output" in {
    val helper = mock[RefreshBodyHelper]
    stubHappyPath(helper)
    val context = mock[ProcessFunction[Event, String]#Context]
    val metrics = metricsFor(newFunction(helper).metricsList())
    val fn = newFunction(helper)
    val ev = event()

    fn.processElement(ev, context, metrics)

    verify(helper).updateContentBody(identifier, "<ecml-body/>")
    verify(context).output(eqTo(config.refreshBodySuccessOutTag), eqTo(ev.getJson()))
    verify(context, never()).output(eqTo(config.failedEventOutTag), anyString())
    metrics.get(config.totalEventsCount) shouldBe 1L
    metrics.get(config.skippedEventCount) shouldBe 0L
  }

  it should "skip the event and count it when the question pools fail validation" in {
    val helper = mock[RefreshBodyHelper]
    stubHappyPath(helper)
    when(helper.validatePools(pools, difficultyRate, 1, identifier)).thenReturn(false)
    val context = mock[ProcessFunction[Event, String]#Context]
    val fn = newFunction(helper)
    val metrics = metricsFor(fn.metricsList())

    fn.processElement(event(), context, metrics)

    verify(helper, never()).updateContentBody(anyString(), anyString())
    verify(context, never()).output(any(), any())
    metrics.get(config.skippedEventCount) shouldBe 1L
    metrics.get(config.totalEventsCount) shouldBe 0L
  }

  it should "skip the event when the content has no difficultyRate" in {
    val helper = mock[RefreshBodyHelper]
    when(helper.getContentMetaData(identifier)).thenReturn(contentMeta)
    when(helper.parseDifficultyMultiplier(contentMeta, config.difficultyMultiplier)).thenReturn(1)
    when(helper.parseDifficultyRate(contentMeta)).thenReturn(Map.empty[String, Map[String, Int]])
    val context = mock[ProcessFunction[Event, String]#Context]
    val fn = newFunction(helper)
    val metrics = metricsFor(fn.metricsList())

    fn.processElement(event(), context, metrics)

    verify(helper, never()).updateContentBody(anyString(), anyString())
    metrics.get(config.skippedEventCount) shouldBe 1L
  }

  it should "push the event to the failed-event output when processing throws" in {
    val helper = mock[RefreshBodyHelper]
    when(helper.getContentMetaData(identifier)).thenThrow(new RuntimeException("learning service down"))
    val context = mock[ProcessFunction[Event, String]#Context]
    val fn = newFunction(helper)
    val metrics = metricsFor(fn.metricsList())

    fn.processElement(event(), context, metrics)

    val captor = ArgumentCaptor.forClass(classOf[String])
    verify(context).output(eqTo(config.failedEventOutTag), captor.capture())
    captor.getValue should include("failInfo")
    captor.getValue should include("learning service down")
    captor.getValue should include("content-publish")
    verify(helper, never()).updateContentBody(anyString(), anyString())
    metrics.get(config.skippedEventCount) shouldBe 0L
  }

  it should "push the event to the failed-event output when the body update fails" in {
    val helper = mock[RefreshBodyHelper]
    stubHappyPath(helper)
    org.mockito.Mockito.doThrow(new RuntimeException("cassandra write failed")).when(helper).updateContentBody(anyString(), anyString())
    val context = mock[ProcessFunction[Event, String]#Context]
    val fn = newFunction(helper)
    val metrics = metricsFor(fn.metricsList())

    fn.processElement(event(), context, metrics)

    verify(context).output(eqTo(config.failedEventOutTag), anyString())
    verify(context, never()).output(eqTo(config.refreshBodySuccessOutTag), anyString())
  }
}
