package org.sunbird.job.content.publish.domain

import com.typesafe.config.{Config, ConfigFactory}
import org.scalatest.{FlatSpec, Matchers}
import org.sunbird.job.content.task.ContentPublishConfig
import org.sunbird.job.util.JSONUtil

class EventSpec extends FlatSpec with Matchers {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())
  private val config: ContentPublishConfig = new ContentPublishConfig(testConf)

  private def event(action: String, identifier: String = "do_1", objectType: String = "Content",
                    mimeType: String = "application/vnd.ekstep.ecml-archive", contentType: String = "Worksheet"): Event =
    new Event(JSONUtil.deserialize[java.util.Map[String, Any]](
      s"""{"eid":"BE_JOB_REQUEST","edata":{"action":"$action","contentType":"$contentType","publish_type":"Public",
         |"metadata":{"identifier":"$identifier","objectType":"$objectType","mimeType":"$mimeType",
         |"pkgVersion":3,"lastPublishedBy":"user_1"}}}""".stripMargin), 0, 0L)

  "Event" should "expose action, identifier, objectType and mimeType from edata" in {
    val ev = event("refresh-body")
    ev.action shouldBe "refresh-body"
    ev.identifier shouldBe "do_1"
    ev.objectType shouldBe "Content"
    ev.mimeType shouldBe "application/vnd.ekstep.ecml-archive"
  }

  it should "expose contentType, publishType, lastPublishedBy and pkgVersion" in {
    val ev = event("publish")
    ev.contentType shouldBe "Worksheet"
    ev.publishType shouldBe "Public"
    ev.lastPublishedBy shouldBe "user_1"
    ev.pkgVersion shouldBe 3.0d
  }

  it should "default the new accessors when the event does not carry them" in {
    val ev = new Event(JSONUtil.deserialize[java.util.Map[String, Any]]("""{"eid":"BE_JOB_REQUEST","edata":{}}"""), 0, 0L)
    ev.action shouldBe ""
    ev.identifier shouldBe ""
    ev.objectType shouldBe ""
    ev.mimeType shouldBe ""
    ev.contentType shouldBe ""
    ev.publishType shouldBe ""
    ev.lastPublishedBy shouldBe ""
    ev.pkgVersion shouldBe 0.0d
  }

  it should "accept publish and refresh-body actions for a supported Content event" in {
    event("publish").validEvent(config) shouldBe true
    event("refresh-body").validEvent(config) shouldBe true
  }

  it should "accept refresh-body for ContentImage" in {
    event("refresh-body", objectType = "ContentImage").validEvent(config) shouldBe true
  }

  it should "reject unknown actions, blank identifiers, unsupported object types and Asset content" in {
    event("update").validEvent(config) shouldBe false
    event("refresh-body", identifier = "").validEvent(config) shouldBe false
    event("refresh-body", objectType = "Questionset").validEvent(config) shouldBe false
    event("refresh-body", mimeType = "application/unsupported").validEvent(config) shouldBe false
    event("refresh-body", contentType = "Asset").validEvent(config) shouldBe false
  }
}
