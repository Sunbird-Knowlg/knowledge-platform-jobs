package org.sunbird.job.publish.helpers.spec

import org.mockito.ArgumentMatchers.{any, anyString, eq => eqTo}
import org.mockito.Mockito
import org.mockito.Mockito.{verify, verifyNoInteractions, when}
import org.scalatest.{FlatSpec, Matchers}
import org.scalatestplus.mockito.MockitoSugar
import org.sunbird.job.content.publish.helpers.RefreshBodyHelper
import org.sunbird.job.content.task.ContentPublishConfig
import org.sunbird.job.util.{CassandraUtil, HTTPResponse, HttpUtil}

class RefreshBodyHelperSpec extends FlatSpec with Matchers with MockitoSugar {

  private def newHelper(
      httpUtil: HttpUtil = mock[HttpUtil],
      cassandraUtil: CassandraUtil = mock[CassandraUtil],
      config: ContentPublishConfig = {
        val c = mock[ContentPublishConfig]
        when(c.searchServiceURL).thenReturn("http://search/v3/search")
        c
      }
  ): RefreshBodyHelper = new RefreshBodyHelper(config, httpUtil, cassandraUtil)

  // ----- parseDifficultyRate ------------------------------------------------

  "parseDifficultyRate" should "parse per-OE nested map and lowercase level keys" in {
    val helper = newHelper()
    val meta: Map[String, AnyRef] = Map(
      "difficultyRate" -> """{"oe1":{"Easy":2,"MEDIUM":1,"hard":3}}"""
    )
    val out = helper.parseDifficultyRate(meta)
    out shouldBe Map("oe1" -> Map("easy" -> 2, "medium" -> 1, "hard" -> 3))
  }

  it should "return empty map when difficultyRate field is missing" in {
    val helper = newHelper()
    helper.parseDifficultyRate(Map.empty) shouldBe Map.empty[String, Map[String, Int]]
  }

  it should "return empty map on malformed JSON" in {
    val helper = newHelper()
    val meta: Map[String, AnyRef] = Map("difficultyRate" -> "not-json")
    helper.parseDifficultyRate(meta) shouldBe Map.empty[String, Map[String, Int]]
  }

  it should "drop unknown level keys while keeping known ones" in {
    val helper = newHelper()
    val meta: Map[String, AnyRef] = Map(
      "difficultyRate" -> """{"oe1":{"easy":1,"moderate":9,"hard":2}}"""
    )
    helper.parseDifficultyRate(meta) shouldBe Map("oe1" -> Map("easy" -> 1, "hard" -> 2))
  }

  // ----- parseDifficultyMultiplier -----------------------------------------

  "parseDifficultyMultiplier" should "read an int value from metadata" in {
    val helper = newHelper()
    helper.parseDifficultyMultiplier(Map("difficultyMultiplier" -> Int.box(7)), 5) shouldBe 7
  }

  it should "parse a string-encoded int from metadata" in {
    val helper = newHelper()
    helper.parseDifficultyMultiplier(Map("difficultyMultiplier" -> "3"), 5) shouldBe 3
  }

  it should "fall back when the field is missing" in {
    val helper = newHelper()
    helper.parseDifficultyMultiplier(Map.empty, 5) shouldBe 5
  }

  it should "fall back on non-numeric values" in {
    val helper = newHelper()
    helper.parseDifficultyMultiplier(Map("difficultyMultiplier" -> "abc"), 5) shouldBe 5
  }

  // ----- levelToQlevel ------------------------------------------------------

  "levelToQlevel" should "map all three known levels to their qlevel values" in {
    val helper = newHelper()
    helper.levelToQlevel("easy") shouldBe "EASY"
    helper.levelToQlevel("medium") shouldBe "MEDIUM"
    helper.levelToQlevel("hard") shouldBe "DIFFICULT"
  }

  it should "normalize case before mapping" in {
    val helper = newHelper()
    helper.levelToQlevel("Hard") shouldBe "DIFFICULT"
    helper.levelToQlevel("MEDIUM") shouldBe "MEDIUM"
  }

  // ----- validatePools ------------------------------------------------------

  "validatePools" should "return true when every cell meets its target" in {
    val helper = newHelper()
    val difficultyRate = Map("oe1" -> Map("easy" -> 2, "hard" -> 1))
    val pools = Map(
      ("oe1", "easy") -> List("e1", "e2", "e3", "e4"), // target 4
      ("oe1", "hard") -> List("h1", "h2")              // target 2
    )
    helper.validatePools(pools, difficultyRate, multiplier = 2, identifier = "cid") shouldBe true
  }

  it should "return false when any cell falls short of its target" in {
    val helper = newHelper()
    val difficultyRate = Map("oe1" -> Map("easy" -> 2))
    val pools = Map(("oe1", "easy") -> List("e1", "e2", "e3")) // target 4, got 3
    helper.validatePools(pools, difficultyRate, multiplier = 2, identifier = "cid") shouldBe false
  }

  it should "ignore cells with target zero even when the pool is empty" in {
    val helper = newHelper()
    val difficultyRate = Map("oe1" -> Map("easy" -> 0, "hard" -> 0))
    val pools = Map.empty[(String, String), List[String]]
    helper.validatePools(pools, difficultyRate, multiplier = 5, identifier = "cid") shouldBe true
  }

  it should "dedupe the fetched pool before comparing to target" in {
    val helper = newHelper()
    val difficultyRate = Map("oe1" -> Map("easy" -> 1))
    // target = 2, pool has 3 entries but only 1 unique → shortfall
    val pools = Map(("oe1", "easy") -> List("e1", "e1", "e1"))
    helper.validatePools(pools, difficultyRate, multiplier = 2, identifier = "cid") shouldBe false
  }

  // ----- fetchPoolsPerOE (with HTTP mock) -----------------------------------

  "fetchPoolsPerOE" should "skip HTTP calls for zero-target cells" in {
    val httpUtil = mock[HttpUtil]
    val helper = newHelper(httpUtil = httpUtil)
    val difficultyRate = Map("oe1" -> Map("easy" -> 0, "hard" -> 0))

    val pools = helper.fetchPoolsPerOE(difficultyRate, multiplier = 5)

    pools(("oe1", "easy")) shouldBe empty
    pools(("oe1", "hard")) shouldBe empty
    verifyNoInteractions(httpUtil)
  }

  it should "return the full pool when search returns enough candidates" in {
    val httpUtil = mock[HttpUtil]
    val helper = newHelper(httpUtil = httpUtil)
    val searchBody =
      """{"result":{"count":3,"items":[
        |{"identifier":"i1","qlevel":"EASY"},
        |{"identifier":"i2","qlevel":"EASY"},
        |{"identifier":"i3","qlevel":"EASY"}
        |]}}""".stripMargin
    when(httpUtil.post(eqTo("http://search/v3/search"), anyString(), any[Map[String, String]]())).thenReturn(HTTPResponse(200, searchBody))

    val difficultyRate = Map("oe1" -> Map("easy" -> 1))
    val pools = helper.fetchPoolsPerOE(difficultyRate, multiplier = 2) // target 2

    val picked = pools(("oe1", "easy"))
    picked should have size 2
    picked.toSet.subsetOf(Set("i1", "i2", "i3")) shouldBe true
  }

  it should "return empty list when search http call fails" in {
    val httpUtil = mock[HttpUtil]
    val helper = newHelper(httpUtil = httpUtil)
    when(httpUtil.post(anyString(), anyString(), any[Map[String, String]]())).thenReturn(HTTPResponse(500, ""))

    val difficultyRate = Map("oe1" -> Map("easy" -> 1))
    val pools = helper.fetchPoolsPerOE(difficultyRate, multiplier = 2)

    pools(("oe1", "easy")) shouldBe empty
  }

  it should "issue one search call per non-zero cell" in {
    val httpUtil = mock[HttpUtil]
    val helper = newHelper(httpUtil = httpUtil)
    val searchBody = """{"result":{"count":1,"items":[{"identifier":"i1","qlevel":"EASY"}]}}"""
    when(httpUtil.post(anyString(), anyString(), any[Map[String, String]]())).thenReturn(HTTPResponse(200, searchBody))

    val difficultyRate = Map(
      "oe1" -> Map("easy" -> 1, "medium" -> 0, "hard" -> 1),
      "oe2" -> Map("easy" -> 0, "medium" -> 1, "hard" -> 0)
    )
    helper.fetchPoolsPerOE(difficultyRate, multiplier = 1)

    // easy oe1, hard oe1, medium oe2 → 3 calls; zero-target cells skipped
    verify(httpUtil, Mockito.times(3)).post(anyString(), anyString(), any[Map[String, String]]())
  }
}
