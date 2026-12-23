# Design Document

## 1. Partition count and message key

The topic has 4 partitions ([`src/pipeline/config.py:59`](src/pipeline/config.py#L59), [`src/pipeline/producer.py:41`](src/pipeline/producer.py#L41)) and the message key is `bus_id` ([`src/pipeline/producer.py:81`](src/pipeline/producer.py#L81)).

I chose `bus_id` because the windows are calculated per bus. Kafka puts all messages with the same key into the same partition, so one consumer sees all events of a bus. With 20 buses, the 4 partitions get 5, 4, 5 and 6 buses, so the load is close to even. Four partitions also allow up to 4 consumers. More partitions would not help much with only 20 buses.

This guarantees that the events of one bus are read in the order they were sent. There is no order between different buses, and I do not need it because every bus has its own watermark. The producer is idempotent ([`src/pipeline/producer.py:58`](src/pipeline/producer.py#L58)), so a network retry does not change the order. The number of partitions should not be changed later, because then a key could move to another partition.

Kafka keeps the sending order, not the event time order. Late events are sent late on purpose, and the windowing code handles them.

## 2. Consumer killed after the database write but before the offset commit

Nothing is lost and nothing is counted twice.

The order is in `handle`: first the database write ([`src/pipeline/consumer.py:115`](src/pipeline/consumer.py#L115)), then the Kafka commit ([`src/pipeline/consumer.py:117`](src/pipeline/consumer.py#L117)). The line that makes this safe is [`src/pipeline/store.py:72`](src/pipeline/store.py#L72). It puts the windows, late events, dead letters, processed IDs, watermarks and next offsets into one transaction.

After the restart, the consumer does not trust the old Kafka offset. It reads the next offset from PostgreSQL ([`src/pipeline/consumer.py:46`](src/pipeline/consumer.py#L46)) and loads the open windows and watermarks ([`src/pipeline/consumer.py:50-52`](src/pipeline/consumer.py#L50-L52)). So it continues exactly after the last saved batch.

There are two more protections if the same events are read again:

- The upsert writes the full count and does not add to the old one ([`src/pipeline/store.py:12-16`](src/pipeline/store.py#L12-L16)).
- Events with a known ID are skipped ([`src/pipeline/consumer.py:80-82`](src/pipeline/consumer.py#L80-L82)).

If the consumer is killed before the database write finishes, PostgreSQL rolls the transaction back and the batch is read again.

An upsert alone would not be enough. The open windows are in memory, so after a restart the consumer could overwrite a full count with a smaller one. That is why the state is saved together with the results.

This is tested in [`tests/test_consumer.py:118`](tests/test_consumer.py#L118) and with real processes in [`scripts/crash_test.py:21-33`](scripts/crash_test.py#L21-L33). After 5 crashes, all three result tables were identical to a clean run.

## 3. When a window is closed

Every bus has a watermark: its newest event time minus the allowed lateness ([`src/pipeline/windowing.py:28-30`](src/pipeline/windowing.py#L28-L30)). A window is closed when its end is less than or equal to the watermark ([`src/pipeline/windowing.py:51-57`](src/pipeline/windowing.py#L51-L57)). Only event time is used, never the clock of the computer, so the result does not depend on the replay speed.

Example with my 60 second window and 30 seconds of lateness: the window 08:00:00 to 08:01:00 closes when an event with time 08:01:30 or later arrives.

For every event the consumer checks if its window is already closed ([`src/pipeline/windowing.py:32-35`](src/pipeline/windowing.py#L32-L35)). If it is open, the event updates the correct window, even if it is out of order. If it is closed, the event goes to `late_events` with its window and the watermark ([`src/pipeline/consumer.py:84-89`](src/pipeline/consumer.py#L84-L89)). The saved result does not change.

A weakness is that a bus that stops sending never closes its last window. The count is still in the table, but `is_closed` stays false.

## 4. Delivery guarantee

From Kafka to the consumer the guarantee is at-least-once, because the offset is committed after the write ([`src/pipeline/consumer.py:158`](src/pipeline/consumer.py#L158)). In PostgreSQL the effect is exactly-once, because results and offset are saved in one transaction and repeated IDs are skipped.

If the producer is started again, it sends the same event IDs, so the windows do not change. Malformed messages often have no usable ID, so `dead_letters` uses the Kafka position as key ([`migrations/001_create_results.sql:30`](migrations/001_create_results.sql#L30)). A second replay adds them again as new messages.

What I would change to make it stronger:

- Use 3 Kafka brokers with replication factor 3 and `min.insync.replicas=2`. Now there is one broker, so losing its disk loses events.
- Add a replica and backups for PostgreSQL.
- Delete old rows from `processed_events`, because the table grows forever.
- Check in the transaction that the saved offset did not change, so an old consumer that was paused during a rebalance cannot overwrite newer results.

## 5. Measurements

On my laptop (Apple M5) the consumer processes about 100,000 events per second with a batch size of 1000 and about 57,000 with a batch size of 100. With batch size 1000 it is limited by the single Python process, which spends 56% of the time on validation and windowing. With batch size 100 the database write takes the most time (52%), because there are 10 times more transactions. The method, the machine and the time of each step are in the [README](README.md#measurements). The timers are in [`src/pipeline/consumer.py:112-120`](src/pipeline/consumer.py#L112-L120).

## 6. Verification

[`scripts/verify.py:30`](scripts/verify.py#L30) calculates the windows again from `stream.jsonl` with Pandas. It does not use the validation or windowing code of the pipeline. It compares the counts, averages, late events and dead letters with PostgreSQL.
