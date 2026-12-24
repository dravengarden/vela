---
description: What Vela promises about stored data and answers, what it does not, and where each promise is specified.
---

# Guarantees

Read this before you rely on Vela for something important. The binding text of each rule, with
the tests that check it, is in the [specifications](../specs/README.md). The HTTP interface is in
[OpenAPI](../spec/openapi.yaml).

## Your application comes first

Vela must not slow down or stop the application that it observes. Where the two are in conflict,
Vela loses data and not time. That decision explains most of the rows below.

## Collecting

| Question | Answer |
| --- | --- |
| When does the server confirm logs and traces? | When they are appended to the file, not when the disk has them. A request can be accepted in part: the answer counts the rejected records |
| What does a crash lose? | Less than the last second of confirmed logs and traces: they go to the disk every `sync_interval`, which is 250 ms. Set it to `"0s"` to wait for the disk each time |
| And metrics? | They are confirmed when they are durable |
| Is each record stored exactly once? | No. A sender that tries again can store a record twice. A [`vela.key`](storage.md#superseded-records-keys) makes repeats count once |
| What if the server is down? | The SDK in your application decides. Most drop data when their queue is full |
| Who can write to a stream? | One process. It holds a lock |

`vela pull` waits until the disk has a record before it moves on, so it skips nothing in the
[journal](guides/journal.md). It can send a record twice after a restart.

## Answers

- Commands that read take no lock, change nothing, and work while the server is down.
- Every answer states its [coverage](concepts/coverage.md). A known gap is never silent.
- An answer cannot be complete about data that never arrived.
- If two sources have the same record, a combined answer has it twice.
- Data from another version of the format is refused and left as it is.

## Keeping

- Data is removed by age and size, whole files at a time.
- A [kept stream](guides/retention.md#keep-a-stream-for-good) is never removed. It refuses new data
  when it is full.
- Damaged files are found by their checksums, reported, and not repaired.
- Before 1.0, a new version can change the format, and does not convert old data.

## Privacy and access

- Nothing leaves the machine unless you configure a webhook.
- Directories have the mode 0700 and files 0600. A group can get read access.
- Text that looks like a credential is removed before a record is stored. This is a safety net: it
  knows common forms only, and does not know personal data.
- A webhook has at most 4 KiB, is signed, and sends only the attributes that you allow. It can be
  sent more than once, or dropped if the receiver does not answer.

More on this is in the [security policy](../SECURITY.md).
