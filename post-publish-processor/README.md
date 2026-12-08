# Post Publish Processor

Post Publish Processor job runs the follow-up work after a Collection is published. This README covers the activity batch creation for Competency Framework content.

## Activity Batch Creation

When a `post-publish-process` event arrives for a content-collection, the job checks the node in Neo4j. If the node's `primaryCategory` is in `activity.batch.creation.primaryCategories` and the node has no existing batches, the job calls the LMS private batch API (`/private/v1/batch/create`) to create an open batch with the current date (in `job.timezone`) as the start date.

Content that already has a batch is skipped, so repeated publishes do not create duplicate batches. Feature is off by default.

### Configuration

| Key | Default | Description |
|---|---|---|
| `activity.batch.creation.enabled` | `false` | Turns activity batch creation on or off. |
| `activity.batch.creation.primaryCategories` | `["Competency Framework"]` | Primary categories eligible for an activity batch. Matched case-insensitively. |
| `job.timezone` | `Asia/Kolkata` | Timezone used to compute the batch start date. Applies to activity batches only. |
| `task.activity_batch_create.parallelism` | `1` | Parallelism of the activity batch create sink. Used only when creation is enabled. |
| `service.lms.basePath` | | LMS base URL. The batch create call goes to `<lms basePath>/private/v1/batch/create`. |

Metrics: `activity-batch-creation-count`, `activity-batch-creation-success-count`, `activity-batch-creation-failed-count`.

A failed LMS call is counted in `activity-batch-creation-failed-count` and the error is rethrown, the same way the existing batch create function behaves.

## Build

```
mvn clean install -pl post-publish-processor -am
```

Run the job on Flink as described in the other job READMEs in this repository, for example `./bin/flink run <knowledge-platform-jobs>/post-publish-processor/target/post-publish-processor-1.0.0.jar`.
