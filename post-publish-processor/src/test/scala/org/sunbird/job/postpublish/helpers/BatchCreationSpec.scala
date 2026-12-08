package org.sunbird.job.postpublish.helpers

import com.typesafe.config.{Config, ConfigFactory}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, anyString, eq => eqTo}
import org.mockito.Mockito.{verify, when}
import org.scalatest.{FlatSpec, Matchers}
import org.scalatestplus.mockito.MockitoSugar
import org.sunbird.job.postpublish.task.PostPublishProcessorConfig
import org.sunbird.job.util.{HTTPResponse, HttpUtil, JSONUtil, Neo4JUtil}

import java.util
import scala.collection.JavaConverters._

class BatchCreationSpec extends FlatSpec with Matchers with MockitoSugar {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())
  private implicit val config: PostPublishProcessorConfig = new PostPublishProcessorConfig(testConf)

  private class TestBatchCreation extends BatchCreation

  private def activeMetadata(extra: Map[String, AnyRef] = Map.empty): util.Map[String, AnyRef] = {
    val m = new util.HashMap[String, AnyRef]()
    m.put("identifier", "do_cf_1")
    m.put("name", "Competency Framework Activity")
    m.put("description", "A competency activity")
    m.put("createdBy", "user_1")
    m.put("primaryCategory", "Competency Framework")
    extra.foreach { case (k, v) => m.put(k, v) }
    m
  }

  "createActivityBatch" should "post the activity batch request to the LMS private batch API" in {
    val httpUtil = mock[HttpUtil]
    when(httpUtil.post(anyString(), anyString(), any())).thenReturn(HTTPResponse(200, "{}"))
    val bodyCaptor = ArgumentCaptor.forClass(classOf[String])

    new TestBatchCreation().createActivityBatch(activeMetadata(), "2026-11-12")(config, httpUtil)

    verify(httpUtil).post(eqTo(config.activityBatchCreateAPIPath), bodyCaptor.capture(), any())
    val payload = JSONUtil.deserialize[Map[String, AnyRef]](bodyCaptor.getValue)
    val request = payload("request").asInstanceOf[Map[String, AnyRef]]
    request("activityId") shouldBe "do_cf_1"
    request("activityType") shouldBe "Competency Framework"
    request("name") shouldBe "Competency Framework Activity"
    request("description") shouldBe "A competency activity"
    request("enrollmentType") shouldBe "open"
    request("startDate") shouldBe "2026-11-12"
    request("createdBy") shouldBe "user_1"
    request("mentors").asInstanceOf[List[AnyRef]] shouldBe Nil
  }

  it should "leave description empty when the content has none" in {
    val httpUtil = mock[HttpUtil]
    when(httpUtil.post(anyString(), anyString(), any())).thenReturn(HTTPResponse(200, "{}"))
    val bodyCaptor = ArgumentCaptor.forClass(classOf[String])
    val metadata = activeMetadata()
    metadata.remove("description")

    new TestBatchCreation().createActivityBatch(metadata, "2026-11-12")(config, httpUtil)

    verify(httpUtil).post(anyString(), bodyCaptor.capture(), any())
    val payload = JSONUtil.deserialize[Map[String, AnyRef]](bodyCaptor.getValue)
    val request = payload("request").asInstanceOf[Map[String, AnyRef]]
    request("description") shouldBe ""
  }

  it should "throw when the LMS responds with a non-200 status" in {
    val httpUtil = mock[HttpUtil]
    when(httpUtil.post(anyString(), anyString(), any())).thenReturn(HTTPResponse(500, "{\"params\":{\"err\":\"boom\"}}"))
    intercept[Exception] {
      new TestBatchCreation().createActivityBatch(activeMetadata(), "2026-11-12")(config, httpUtil)
    }.getMessage should include("do_cf_1")
  }

  "isActivityBatchEligible" should "match the configured primaryCategory case-insensitively" in {
    new TestBatchCreation().isActivityBatchEligible(activeMetadata())(config) shouldBe true
    val lower = activeMetadata(Map("primaryCategory" -> "competency framework"))
    new TestBatchCreation().isActivityBatchEligible(lower)(config) shouldBe true
  }

  it should "reject other primary categories" in {
    val course = activeMetadata(Map("primaryCategory" -> "Course"))
    new TestBatchCreation().isActivityBatchEligible(course)(config) shouldBe false
  }

  it should "reject empty metadata" in {
    new TestBatchCreation().isActivityBatchEligible(new util.HashMap[String, AnyRef]())(config) shouldBe false
  }

  it should "use the categories from activity.batch.creation.primaryCategories" in {
    val custom = new PostPublishProcessorConfig(ConfigFactory.parseString(
      """activity.batch.creation.primaryCategories = ["Course Activity"]""").withFallback(testConf))
    val metadata = activeMetadata(Map("primaryCategory" -> "Course Activity"))
    new TestBatchCreation().isActivityBatchEligible(metadata)(custom) shouldBe true
    new TestBatchCreation().isActivityBatchEligible(activeMetadata())(custom) shouldBe false
  }

  "isActivityBatchExists" should "return false when the batches field is missing or blank" in {
    new TestBatchCreation().isActivityBatchExists(new util.HashMap[String, AnyRef]()) shouldBe false
    new TestBatchCreation().isActivityBatchExists(activeMetadata(Map("batches" -> "  "))) shouldBe false
  }

  it should "return false for an empty batches list" in {
    new TestBatchCreation().isActivityBatchExists(activeMetadata(Map("batches" -> "[]"))) shouldBe false
  }

  it should "return true when the content already has a batch" in {
    new TestBatchCreation().isActivityBatchExists(activeMetadata(Map("batches" -> """[{"batchId":"b1"}]"""))) shouldBe true
  }

  it should "treat unparseable batches metadata as existing to avoid duplicate batches" in {
    new TestBatchCreation().isActivityBatchExists(activeMetadata(Map("batches" -> "not-json"))) shouldBe true
  }

  "getActivityBatchDetails" should "return batch details for an eligible content without batches" in {
    val neo4j = mock[Neo4JUtil]
    when(neo4j.getNodeProperties("do_cf_1")).thenReturn(activeMetadata(Map("createdFor" -> new util.ArrayList[String](List("org_1").asJava))))

    val details = new TestBatchCreation().getActivityBatchDetails("do_cf_1")(neo4j, config)

    details.get("identifier") shouldBe "do_cf_1"
    details.get("primaryCategory") shouldBe "Competency Framework"
    details.get("name") shouldBe "Competency Framework Activity"
    details.get("createdBy") shouldBe "user_1"
    details.get("createdFor").asInstanceOf[util.List[String]].asScala.toList shouldBe List("org_1")
  }

  it should "return an empty map when the content already has a batch" in {
    val neo4j = mock[Neo4JUtil]
    when(neo4j.getNodeProperties("do_cf_1")).thenReturn(activeMetadata(Map("batches" -> """[{"batchId":"b1"}]""")))
    new TestBatchCreation().getActivityBatchDetails("do_cf_1")(neo4j, config).isEmpty shouldBe true
  }

  it should "return an empty map when the primary category is not eligible" in {
    val neo4j = mock[Neo4JUtil]
    when(neo4j.getNodeProperties("do_course_1")).thenReturn(activeMetadata(Map("primaryCategory" -> "Course")))
    new TestBatchCreation().getActivityBatchDetails("do_course_1")(neo4j, config).isEmpty shouldBe true
  }
}
