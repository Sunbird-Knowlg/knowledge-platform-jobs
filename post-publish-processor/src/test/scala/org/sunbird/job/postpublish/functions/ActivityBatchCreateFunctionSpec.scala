package org.sunbird.job.postpublish.functions

import com.typesafe.config.{Config, ConfigFactory}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyString, eq => eqTo}
import org.mockito.Mockito.{verify, when}
import org.scalatest.{FlatSpec, Matchers}
import org.scalatestplus.mockito.MockitoSugar
import org.sunbird.job.Metrics
import org.sunbird.job.postpublish.task.PostPublishProcessorConfig
import org.sunbird.job.util.{HTTPResponse, HttpUtil, JSONUtil}

import java.util
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

class ActivityBatchCreateFunctionSpec extends FlatSpec with Matchers with MockitoSugar {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())
  private val config: PostPublishProcessorConfig = new PostPublishProcessorConfig(testConf)

  private def eData(): util.Map[String, AnyRef] = {
    val m = new util.HashMap[String, AnyRef]()
    m.put("identifier", "do_cf_1")
    m.put("name", "Competency Framework Activity")
    m.put("primaryCategory", "Competency Framework")
    m
  }

  private def metricsFor(fn: ActivityBatchCreateFunction): Metrics = {
    val map = new ConcurrentHashMap[String, AtomicLong]()
    fn.metricsList().foreach(name => map.put(name, new AtomicLong(0L)))
    Metrics(map)
  }

  "ActivityBatchCreateFunction.processElement" should "create the activity batch through the LMS API and count success" in {
    val httpUtil = mock[HttpUtil]
    when(httpUtil.post(anyString(), anyString(), any())).thenReturn(HTTPResponse(200, "{\"responseCode\":\"OK\"}"))
    val fn = new ActivityBatchCreateFunction(config, httpUtil)
    val metrics = metricsFor(fn)
    val bodyCaptor = ArgumentCaptor.forClass(classOf[String])

    fn.processElement(eData(), null, metrics)

    verify(httpUtil).post(eqTo("http://localhost/lms/private/v1/batch/create"), bodyCaptor.capture(), any())
    val payload = JSONUtil.deserialize[Map[String, AnyRef]](bodyCaptor.getValue)
    val request = payload("request").asInstanceOf[Map[String, AnyRef]]
    request("activityId") shouldBe "do_cf_1"
    request("activityType") shouldBe "Competency Framework"
    request("startDate").toString should fullyMatch regex "\\d{4}-\\d{2}-\\d{2}"
    metrics.get(config.activityBatchCreationCount) shouldBe 1L
    metrics.get(config.activityBatchCreationSuccessCount) shouldBe 1L
    metrics.get(config.activityBatchCreationFailedCount) shouldBe 0L
  }

  it should "count the failure and rethrow when the LMS responds with an error" in {
    val httpUtil = mock[HttpUtil]
    when(httpUtil.post(anyString(), anyString(), any())).thenReturn(HTTPResponse(500, "{}"))
    val fn = new ActivityBatchCreateFunction(config, httpUtil)
    val metrics = metricsFor(fn)

    intercept[Exception] {
      fn.processElement(eData(), null, metrics)
    }
    metrics.get(config.activityBatchCreationCount) shouldBe 1L
    metrics.get(config.activityBatchCreationSuccessCount) shouldBe 0L
    metrics.get(config.activityBatchCreationFailedCount) shouldBe 1L
  }

  it should "count the failure when the HTTP call itself throws" in {
    val httpUtil = mock[HttpUtil]
    when(httpUtil.post(anyString(), anyString(), any())).thenThrow(new RuntimeException("connection refused"))
    val fn = new ActivityBatchCreateFunction(config, httpUtil)
    val metrics = metricsFor(fn)

    intercept[RuntimeException] {
      fn.processElement(eData(), null, metrics)
    }
    metrics.get(config.activityBatchCreationFailedCount) shouldBe 1L
  }
}
