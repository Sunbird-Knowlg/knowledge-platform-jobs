# Content Publish

Content Publish job publishes Content and ContentImage events. This README covers the `refresh-body` action, which rebuilds the ECML body of a level exam from Live assessment items.

## Refresh Body

An event with `edata.action = refresh-body` is routed to `RefreshBodyFunction`. It does not republish the content.

1. Read the content metadata from the content read API (`service.content.basePath`).
2. Read `difficultyRate` from the content. It is a map of observable element id to level counts, for example `{"oe1": {"easy": 2, "medium": 1, "hard": 1}}`. Level keys are case-insensitive. Unknown levels are dropped.
3. For each observable element and level, select Live `mcq` AssessmentItems with the matching qlevel (easy→EASY, medium→MEDIUM, hard→DIFFICULT). Search uses `service.search.basePath`. Select `count × multiplier` items. The multiplier is `difficultyMultiplier` from the content, or `difficulty.multiplier` from config if the content does not set it.
4. Check that every cell has enough items. If any cell is short, the event is skipped and `skipped-event-count` is incremented.
5. Fetch the selected items from the learning service (`service.learning_service.basePath`), rebuild the ECML body and update the content `body` in Cassandra.
6. Emit the event to `kafka.refresh_body.topic`.

If an exception is thrown, the event is sent to `kafka.error.topic` with a `failInfo` field.

### Event Example

```json
{
  "eid": "BE_JOB_REQUEST",
  "ets": 1763000000000,
  "mid": "LP.1763000000000.0a1b2c3d",
  "actor": { "id": "content-publish", "type": "System" },
  "context": { "pdata": { "id": "org.sunbird.platform", "ver": "1.0" } },
  "object": { "id": "do_1234567890", "type": "Content" },
  "edata": {
    "action": "refresh-body",
    "publish_type": "Public",
    "metadata": {
      "identifier": "do_1234567890",
      "objectType": "Content",
      "mimeType": "application/vnd.ekstep.ecml-archive",
      "pkgVersion": 1,
      "lastPublishedBy": "user_1234"
    }
  }
}
```

The content also needs `difficultyRate` in its metadata. `difficultyMultiplier` is optional.

### Configuration

| Key | Description |
|---|---|
| `kafka.refresh_body.topic` | Topic that receives successfully refreshed events. |
| `difficulty.multiplier` | Default multiplier for item counts when the content does not set `difficultyMultiplier`. |
| `service.content.basePath` | Content service base URL (content read). |
| `service.search.basePath` | Search service base URL (AssessmentItem search). |
| `service.learning_service.basePath` | Learning service base URL (assessment item read). |
| `content.publish.defaults.isShuffleOption` | Optional. Default `true`. Used when the item does not set it. |
| `content.publish.defaults.isPartialScore` | Optional. Default `true`. Used when the item does not set it. |

The refresh-body values in `src/main/resources/content-publish.conf` are placeholders. Each deployment must set the service hosts, `kafka.refresh_body.topic` and `difficulty.multiplier` for its environment. The job fails at startup if these keys are missing.

## Build

```
mvn clean install -pl publish-pipeline/content-publish -am
```

Run the job on Flink as described in the other job READMEs in this repository, for example `./bin/flink run <knowledge-platform-jobs>/publish-pipeline/content-publish/target/content-publish-1.0.0.jar`.
