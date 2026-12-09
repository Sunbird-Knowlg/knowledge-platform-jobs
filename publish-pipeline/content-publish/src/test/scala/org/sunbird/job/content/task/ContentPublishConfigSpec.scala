package org.sunbird.job.content.task

import com.typesafe.config.{Config, ConfigFactory}
import org.scalatest.{FlatSpec, Matchers}

class ContentPublishConfigSpec extends FlatSpec with Matchers {

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())

  private def configWith(overrides: String): ContentPublishConfig =
    new ContentPublishConfig(ConfigFactory.parseString(overrides).withFallback(testConf))

  "ContentPublishConfig" should "read refresh-body keys from config" in {
    val config = new ContentPublishConfig(testConf)
    config.refreshBodyTopic shouldBe "sunbirddev.content.refresh_body.request"
    config.difficultyMultiplier shouldBe 1
    config.refreshBodyOutTag.getId shouldBe "refresh-body"
    config.refreshBodySuccessOutTag.getId shouldBe "refresh-body-success"
  }

  it should "build content, search and learning service URLs from the base paths" in {
    val config = new ContentPublishConfig(testConf)
    config.contentReadURL shouldBe "http://localhost/content/content/v3/read/"
    config.searchServiceURL shouldBe "http://localhost/search/v3/search"
    config.learningServiceURL shouldBe "http://localhost:8080/learning-service/assessment/v3/items/read/"
  }

  it should "default isShuffleOption and isPartialScore to true when content.publish.defaults is absent" in {
    val config = new ContentPublishConfig(testConf)
    config.defaultIsShuffleOption shouldBe true
    config.defaultIsPartialScore shouldBe true
  }

  it should "override the content.publish.defaults flags when configured" in {
    val config = configWith(
      """content.publish.defaults.isShuffleOption = false
        |content.publish.defaults.isPartialScore = false
        |""".stripMargin)
    config.defaultIsShuffleOption shouldBe false
    config.defaultIsPartialScore shouldBe false
  }

  it should "read a difficulty multiplier override" in {
    configWith("difficulty.multiplier = 4").difficultyMultiplier shouldBe 4
  }
}
