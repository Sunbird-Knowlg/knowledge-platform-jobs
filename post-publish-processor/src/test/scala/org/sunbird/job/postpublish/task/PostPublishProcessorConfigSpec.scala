package org.sunbird.job.postpublish.task

import com.typesafe.config.{Config, ConfigFactory}
import org.scalatest.{FlatSpec, Matchers}

import scala.collection.JavaConverters._

class PostPublishProcessorConfigSpec extends FlatSpec with Matchers {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())

  private def configWith(overrides: String): PostPublishProcessorConfig =
    new PostPublishProcessorConfig(ConfigFactory.parseString(overrides).withFallback(testConf))

  "PostPublishProcessorConfig" should "disable activity batch creation and default the category list when not configured" in {
    val config = new PostPublishProcessorConfig(testConf)
    config.activityBatchCreationEnabled shouldBe false
    config.activityBatchCategories.asScala.toList shouldBe List("Competency Framework")
  }

  it should "default the job timezone to Asia/Kolkata" in {
    new PostPublishProcessorConfig(testConf).timezone shouldBe "Asia/Kolkata"
  }

  it should "read the activity batch parallelism and build the LMS activity batch API path" in {
    val config = new PostPublishProcessorConfig(testConf)
    config.activityBatchCreateParallelism shouldBe 1
    config.activityBatchCreateAPIPath shouldBe "http://localhost/lms/private/v1/batch/create"
  }

  it should "read activity batch creation overrides" in {
    val config = configWith(
      """activity.batch.creation.enabled = true
        |activity.batch.creation.primaryCategories = ["Competency Framework", "Course Activity"]
        |job.timezone = "UTC"
        |""".stripMargin)
    config.activityBatchCreationEnabled shouldBe true
    config.activityBatchCategories.asScala.toList shouldBe List("Competency Framework", "Course Activity")
    config.timezone shouldBe "UTC"
  }

  it should "expose the activity batch metric and output tag names" in {
    val config = new PostPublishProcessorConfig(testConf)
    config.activityBatchCreationCount shouldBe "activity-batch-creation-count"
    config.activityBatchCreationSuccessCount shouldBe "activity-batch-creation-success-count"
    config.activityBatchCreationFailedCount shouldBe "activity-batch-creation-failed-count"
    config.activityBatchCreateOutTag.getId shouldBe "activity-batch-create"
  }
}
