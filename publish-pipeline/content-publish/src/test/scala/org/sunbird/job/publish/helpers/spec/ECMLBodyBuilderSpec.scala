package org.sunbird.job.publish.helpers.spec

import com.typesafe.config.{Config, ConfigFactory}
import org.json4s._
import org.json4s.jackson.JsonMethods._
import org.scalatest.{FlatSpec, Matchers}
import org.sunbird.job.content.publish.helpers.ECMLBodyBuilder
import org.sunbird.job.content.task.ContentPublishConfig

class ECMLBodyBuilderSpec extends FlatSpec with Matchers {

  implicit val formats: Formats = DefaultFormats

  private val testConf: Config = ConfigFactory.load("test.conf").withFallback(ConfigFactory.systemEnvironment())

  private def configWith(overrides: String): ContentPublishConfig =
    new ContentPublishConfig(ConfigFactory.parseString(overrides).withFallback(testConf))

  private val defaultConfig: ContentPublishConfig = configWith("")

  private val mcqBody =
    """{"data":{"data":{"question":{"text":"<p>What is 2+2?</p>","image":"","audio":"","audioName":"","hint":""},
      |"options":[{"text":"<p>3</p>","isCorrect":false},{"text":"<p>4</p>","isCorrect":true}]},
      |"config":{"max_score":2,"max_time":30,"layout":"Vertical","questionCount":1,"isShuffleOption":false,
      |"isPartialScore":false,"evalUnordered":false,
      |"metadata":{"templateType":"Vertical","name":"Level Exam","title":"Q1","copyright":"CC","qlevel":"easy","category":"MCQ"}}}}""".stripMargin

  private val mcqBodyWithoutFlags =
    """{"data":{"data":{"question":{"text":"<p>Pick one</p>"},"options":[{"text":"a","isCorrect":true}]},
      |"config":{"max_score":1,"metadata":{"name":"Level Exam","title":"Q2"}}}}""".stripMargin

  private def item(id: String, title: String, body: String, extra: Map[String, AnyRef] = Map.empty): Map[String, AnyRef] =
    Map[String, AnyRef]("identifier" -> id, "title" -> title, "body" -> body, "qlevel" -> "easy",
      "max_score" -> Int.box(2), "observableElement" -> List("oe1")) ++ extra

  private def arr(v: JValue): List[JValue] = v match {
    case JArray(l) => l
    case _ => Nil
  }

  private def str(v: JValue): String = v match {
    case JString(s) => s
    case _ => ""
  }

  private def cdata(v: JValue): String = str(v \ "__cdata")

  // Parsed view of the ECML body: theme -> stages -> (questionset stage, its question set data and config, root questions)
  private def parseBody(body: String) = {
    val json = parse(body)
    val theme = json \ "theme"
    val stages = arr(theme \ "stage")
    val mainStage = stages.head
    val qsObj = arr(mainStage \ "org.ekstep.questionset").head
    (theme, stages, mainStage, qsObj)
  }

  "buildEcmlBodyFromItems" should "build a theme with a main questionset stage and a summary stage" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_1", "Q1", mcqBody)), "Level Exam", defaultConfig)
    val (theme, stages, mainStage, _) = parseBody(body)

    str(theme \ "id") shouldBe "theme"
    str(theme \ "version") shouldBe "1.0"
    (theme \ "compatibilityVersion").extract[Int] shouldBe 2
    stages.size shouldBe 2
    str(theme \ "startStage") shouldBe str(mainStage \ "id")
    str(stages(1) \ "id") shouldBe "summary_stage_id"
    (theme \ "plugin-manifest" \ "plugin") should not be JNothing
  }

  it should "emit question set config with quiz title, summed max score and item count" in {
    val items = List(item("do_1", "Q1", mcqBody), item("do_2", "Q2", mcqBody))
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(items, "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val qsConfig = parse(cdata(qsObj \ "config"))

    str(qsConfig \ "title") shouldBe "Level Exam"
    (qsConfig \ "max_score").extract[Int] shouldBe 4
    (qsConfig \ "total_items").extract[Int] shouldBe 2
    (qsConfig \ "allow_skip").extract[Boolean] shouldBe true
  }

  it should "parse question options and mark the correct one with resvalue 1" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_1", "Q1", mcqBody)), "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val qsItem = arr(parse(cdata(qsObj \ "data"))).head
    val options = arr(qsItem \ "options")

    options.size shouldBe 2
    (options(0) \ "answer").extract[Boolean] shouldBe false
    (options(1) \ "answer").extract[Boolean] shouldBe true
    (options(1) \ "value" \ "resvalue").extract[Int] shouldBe 1
    (options(1) \ "value" \ "resindex").extract[Int] shouldBe 1
  }

  it should "style question and option text and emit one root question per item" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_1", "Q1", mcqBody)), "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val rootQuestions = arr(qsObj \ "org.ekstep.question")
    rootQuestions.size shouldBe 1

    val root = rootQuestions.head
    str(root \ "id") shouldBe "do_1"
    str(root \ "pluginId") shouldBe "org.ekstep.questionunit.mcq"
    str(root \ "templateId") shouldBe "horizontalMCQ"

    val rootData = parse(cdata(root \ "data"))
    str(rootData \ "question" \ "text") shouldBe "<p style='font-size:1.285em;'>What is 2+2?</p>"
    val options = arr(rootData \ "options")
    str(options(0) \ "text") shouldBe "<p style='font-size:1.285em;'>3</p>"
    (options(1) \ "isCorrect").extract[Boolean] shouldBe true
  }

  it should "take shuffle and partial score flags and metadata from the item body config" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_1", "Q1", mcqBody)), "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val rootConfig = parse(cdata(arr(qsObj \ "org.ekstep.question").head \ "config"))

    (rootConfig \ "max_score").extract[Int] shouldBe 2
    (rootConfig \ "max_time").extract[Int] shouldBe 30
    (rootConfig \ "partial_scoring").extract[Boolean] shouldBe false
    (rootConfig \ "isShuffleOption").extract[Boolean] shouldBe false
    str(rootConfig \ "layout") shouldBe "Vertical"
    str(rootConfig \ "metadata" \ "name") shouldBe "Level Exam"
    str(rootConfig \ "metadata" \ "title") shouldBe "Q1"
    str(rootConfig \ "metadata" \ "copyright") shouldBe "CC"
    str(rootConfig \ "metadata" \ "qlevel") shouldBe "EASY"
  }

  it should "fall back to content.publish.defaults for shuffle and partial score when the body does not set them" in {
    val config = configWith(
      """content.publish.defaults.isShuffleOption = false
        |content.publish.defaults.isPartialScore = false
        |""".stripMargin)
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_3", "Q3", mcqBodyWithoutFlags)), "Level Exam", config)
    val (_, _, _, qsObj) = parseBody(body)
    val qsItem = arr(parse(cdata(qsObj \ "data"))).head
    val rootConfig = parse(cdata(arr(qsObj \ "org.ekstep.question").head \ "config"))

    (qsItem \ "isShuffleOption").extract[Boolean] shouldBe false
    (qsItem \ "isPartialScore").extract[Boolean] shouldBe false
    (rootConfig \ "isShuffleOption").extract[Boolean] shouldBe false
    (rootConfig \ "partial_scoring").extract[Boolean] shouldBe false
  }

  it should "default shuffle and partial score to true when no defaults are configured" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_3", "Q3", mcqBodyWithoutFlags)), "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val qsItem = arr(parse(cdata(qsObj \ "data"))).head
    val rootConfig = parse(cdata(arr(qsObj \ "org.ekstep.question").head \ "config"))

    (qsItem \ "isShuffleOption").extract[Boolean] shouldBe true
    (qsItem \ "isPartialScore").extract[Boolean] shouldBe true
    (rootConfig \ "isShuffleOption").extract[Boolean] shouldBe true
    (rootConfig \ "partial_scoring").extract[Boolean] shouldBe true
  }

  it should "use empty copyright and framework and NA template defaults when item metadata is absent" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(item("do_4", "Q4", mcqBodyWithoutFlags)), "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val qsItem = arr(parse(cdata(qsObj \ "data"))).head

    str(qsItem \ "copyright") shouldBe ""
    str(qsItem \ "framework") shouldBe ""
    str(qsItem \ "channel") shouldBe ""
    str(qsItem \ "template") shouldBe "NA"
    str(qsItem \ "template_id") shouldBe "NA"
    str(qsItem \ "subject") shouldBe "domain"
    str(qsItem \ "itemType") shouldBe "UNIT"
    str(qsItem \ "type") shouldBe "mcq"
    str(qsItem \ "category") shouldBe "MCQ"
    str(qsItem \ "status") shouldBe "Live"
    (qsItem \ "isSelected").extract[Boolean] shouldBe true
  }

  it should "fall back to a single correct option when the item has no parseable body" in {
    val noBody = Map[String, AnyRef]("identifier" -> "do_5", "title" -> "Q5")
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(List(noBody), "Level Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val qsItem = arr(parse(cdata(qsObj \ "data"))).head
    val options = arr(qsItem \ "options")

    options.size shouldBe 1
    (options.head \ "answer").extract[Boolean] shouldBe true
    (options.head \ "value" \ "resvalue").extract[Int] shouldBe 0
  }

  it should "produce a valid body with an empty question set when there are no items" in {
    val body = ECMLBodyBuilder.buildEcmlBodyFromItems(Nil, "Empty Exam", defaultConfig)
    val (_, _, _, qsObj) = parseBody(body)
    val qsConfig = parse(cdata(qsObj \ "config"))

    (qsConfig \ "total_items").extract[Int] shouldBe 0
    (qsConfig \ "max_score").extract[Int] shouldBe 0
    arr(parse(cdata(qsObj \ "data"))) shouldBe Nil
    arr(qsObj \ "org.ekstep.question") shouldBe Nil
  }
}
