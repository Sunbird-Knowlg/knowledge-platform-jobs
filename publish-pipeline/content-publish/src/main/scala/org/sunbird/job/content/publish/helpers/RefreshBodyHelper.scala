package org.sunbird.job.content.publish.helpers

import com.datastax.driver.core.querybuilder.QueryBuilder
import org.sunbird.job.content.task.ContentPublishConfig
import org.sunbird.job.util.{CassandraUtil, HttpUtil, JSONUtil}
import java.util
import org.slf4j.LoggerFactory

class RefreshBodyHelper(config: ContentPublishConfig, httpUtil: HttpUtil, cassandraUtil: CassandraUtil) {

  private[this] val logger = LoggerFactory.getLogger(classOf[RefreshBodyHelper])

  private val KnownLevels: Set[String] = Set("easy", "medium", "hard")

  def parseDifficultyRate(contentMeta: Map[String, AnyRef]): Map[String, Map[String, Int]] = {
    val raw = contentMeta.get("difficultyRate").map(_.toString).getOrElse("{}")
    try {
      val parsed = JSONUtil.deserialize[Map[String, Map[String, Int]]](raw)
      parsed.map { case (oeId, levels) =>
        val normalized = levels.flatMap { case (level, count) =>
          val key = level.toLowerCase
          if (KnownLevels.contains(key)) Some(key -> count)
          else {
            logger.warn(s"parseDifficultyRate :: dropping unknown level key '$level' for oeId=$oeId")
            None
          }
        }
        oeId -> normalized
      }
    } catch {
      case e: Exception =>
        logger.error(s"parseDifficultyRate :: failed to parse difficultyRate=$raw", e)
        Map.empty[String, Map[String, Int]]
    }
  }

  def parseDifficultyMultiplier(contentMeta: Map[String, AnyRef], fallback: Int): Int = {
    contentMeta.get("difficultyMultiplier") match {
      case Some(v) =>
        try v.toString.trim.toInt catch {
          case _: Exception =>
            logger.warn(s"parseDifficultyMultiplier :: non-numeric value='$v', falling back to $fallback")
            fallback
        }
      case None => fallback
    }
  }

  def levelToQlevel(level: String): String = level.toLowerCase match {
    case "easy" => "EASY"
    case "medium" => "MEDIUM"
    case "hard" => "DIFFICULT"
    case other => throw new IllegalArgumentException(s"Unknown level: $other")
  }

  def fetchPoolsPerOE(difficultyRate: Map[String, Map[String, Int]], multiplier: Int): Map[(String, String), List[String]] = {
    val cells = for {
      (oeId, levels) <- difficultyRate.toSeq
      (level, count) <- levels.toSeq
    } yield {
      val target = count * multiplier
      val picked =
        if (target <= 0) List.empty[String]
        else {
          val candidates = getIdentifiersForQlevel(levelToQlevel(level), List(oeId))
          val shuffled = pickRandomIdentifiers(candidates, target).distinct
          logger.info(s"fetchPoolsPerOE :: oeId=$oeId, level=$level, qlevel=${levelToQlevel(level)}, count=$count, target=$target, candidates=${candidates.size}, picked=${shuffled.size}")
          shuffled
        }
      (oeId, level) -> picked
    }
    cells.toMap
  }

  def validatePools(pools: Map[(String, String), List[String]], difficultyRate: Map[String, Map[String, Int]], multiplier: Int, identifier: String): Boolean = {
    val shortfalls = for {
      (oeId, levels) <- difficultyRate.toSeq
      (level, count) <- levels.toSeq
      target = count * multiplier
      if target > 0
      got = pools.getOrElse((oeId, level), List.empty[String]).distinct.size
      if got < target
    } yield (oeId, level, got, target)

    if (shortfalls.nonEmpty) {
      shortfalls.foreach { case (oeId, level, got, target) =>
        logger.info(s"validatePools :: shortfall for identifier=$identifier, oeId=$oeId, level=$level, got=$got, target=$target")
      }
      false
    } else true
  }

  def getIdentifiersForQlevel(qlevel: String, observableElements: List[String]): List[String] = {
    logger.info(s"getIdentifiersForQlevel :: qlevel=$qlevel, observableElements=$observableElements")
    try {
      val obsList = new util.ArrayList[String]()
      if (observableElements != null) observableElements.foreach(obsList.add)

      val reqMap = new java.util.HashMap[String, AnyRef]() {
        put("request", new java.util.HashMap[String, AnyRef]() {
          put("filters", new java.util.HashMap[String, AnyRef]() {
            put("status", new util.ArrayList[String]() {{ add("Live") }})
            put("objectType", "AssessmentItem")
            put("type", "mcq")
            put("qlevel", qlevel.toUpperCase)
            put("observableElementIds", obsList)
          })
          put("fields", new util.ArrayList[String]() {{ add("identifier"); add("qlevel") }})
          put("limit", Int.box(1000))
        })
      }

      val reqBody = JSONUtil.serialize(reqMap)
      val httpResponse = httpUtil.post(config.searchServiceURL, reqBody)
      if (httpResponse.status == 200) {
        val response = JSONUtil.deserialize[Map[String, AnyRef]](httpResponse.body)
        val result = response.getOrElse("result", Map.empty[String, AnyRef]).asInstanceOf[Map[String, AnyRef]]
        val items = result.getOrElse("items", List.empty[Map[String, AnyRef]]).asInstanceOf[List[Map[String, AnyRef]]]
        val count = result.getOrElse("count", Int.box(0)).asInstanceOf[Int]

        if (count > 0) {
          items.filter(item => item.contains("identifier") && item.contains("qlevel"))
            .map(item => item.getOrElse("identifier", "").toString)
            .filter(_.nonEmpty)
        } else List.empty[String]
      } else List.empty[String]
    } catch {
      case e: Exception =>
        logger.error(s"getIdentifiersForQlevel :: exception for qlevel=$qlevel", e)
        List.empty[String]
    }
  }

  def pickRandomIdentifiers(identifiers: List[String], count: Int): List[String] = scala.util.Random.shuffle(identifiers).take(count)

  def getItemsByIdentifiers(identifiers: List[String]): List[Map[String, AnyRef]] = {
    if (identifiers.isEmpty) List.empty[Map[String, AnyRef]]
    else {
      try {
        identifiers.flatMap { identifier =>
          try {
            val url = config.learningServiceURL + identifier
            val httpResponse = httpUtil.get(url)
            if (httpResponse.status == 200) {
              val response = JSONUtil.deserialize[Map[String, AnyRef]](httpResponse.body)
              val result = response.getOrElse("result", Map.empty[String, AnyRef]).asInstanceOf[Map[String, AnyRef]]
              val assessmentItem = result.getOrElse("assessment_item", Map.empty[String, AnyRef]).asInstanceOf[Map[String, AnyRef]]
              if (assessmentItem.nonEmpty) Some(assessmentItem)
              else {
                logger.warn(s"getItemsByIdentifiers :: no assessment_item found for identifier=$identifier")
                None
              }
            } else {
              logger.warn(s"getItemsByIdentifiers :: failed to fetch identifier=$identifier, status=${httpResponse.status}")
              None
            }
          } catch {
            case e: Exception =>
              logger.error(s"getItemsByIdentifiers :: exception fetching identifier=$identifier", e)
              None
          }
        }
      } catch {
        case e: Exception =>
          logger.error(s"getItemsByIdentifiers :: exception for ids=$identifiers", e)
          List.empty[Map[String, AnyRef]]
      }
    }
  }

  def buildUpdatedBody(contentMeta: Map[String, AnyRef], items: List[Map[String, AnyRef]]): String = {
    val title = contentMeta.get("name").map(_.toString).getOrElse("")
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(items, title, config)
    logger.info(s"buildUpdatedBody :: built body for title=$title, itemCount=${items.size}")
    body
  }

  def updateContentBody(identifier: String, ecmlBody: String): Unit = {
    val updateQuery = QueryBuilder.update(config.contentKeyspaceName, config.contentTableName)
      .where(QueryBuilder.eq("content_id", identifier))
      .`with`(QueryBuilder.set("body", QueryBuilder.fcall("textAsBlob", ecmlBody)))
    cassandraUtil.upsert(updateQuery.toString)
    logger.info(s"updateContentBody :: upsert executed for id=$identifier")
  }

  def getContentMetaData(identifier: String): Map[String, AnyRef] = {
    try {
      val response = httpUtil.get(config.contentReadURL + identifier)
      val obj = JSONUtil.deserialize[Map[String, AnyRef]](response.body)
      obj.get("result").flatMap(_.asInstanceOf[Map[String, AnyRef]].get("content")).map(_.asInstanceOf[Map[String, AnyRef]]).getOrElse(Map.empty)
    } catch {
      case e: Exception =>
        logger.error(s"getContentMetaData :: exception fetching id=$identifier", e)
        Map.empty[String, AnyRef]
    }
  }
}
