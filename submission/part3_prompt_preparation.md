# Part 3: Prompt Prep

## Task 3.1: Prompt Docs

### 3.1.1 Repo Context



`aiokafka` is basically an async Python client for Apache Kafka. It uses `asyncio` and is made for backend engineers and data scientists who need to process streaming data super fast. Kafka is a system for handling tons of data, so being able to work with it fast is key for microservices right now.

The main problem this library fixes is blocking I/O in Python. Since Python's asyncio runs on one thread, if you use a normal Kafka client that waits for network stuff (like the old `kafka-python` library), your whole app will freeze. This messes up all the good stuff about async programming.

Aiokafka fixes this by giving you an API that feels like normal Python async/await code, but it does all the hard work in the background. It handles connections, partition stuff, and message buffering using non-blocking routines. This means you can write stream processors that handle thousands of events per second while also serving web requests or doing other things at the same time. Basically, `aiokafka` fills a big hole. Without it, if you were building async streaming pipelines, you'd have to use thread pools or totally different languages to get the speed you need, which makes things way harder to build and keep running.



### 3.1.2 Pull Request Description




This PR (pull request 193) adds two new things to `AIOKafkaConsumer`: `seek_to_beginning` and `seek_to_end`. It also updates the group coordinator to be sure partition assignments are done before these seek operations run. Plus, it adds some simple type checking to throw an `IllegalStateError` or `TypeError` if you mess up and pass in bad data.

Before, if a consumer wanted to go back to read old messages or skip a bunch of messages to get to the end, it was hard to do. You had to manually build offset requests and mess with the internal stuff, which was confusing and easy to screw up.

These changes were needed so that people could easily reset offsets on streams. Sometimes a worker crashes or needs to re-process data, so it needs to be able to easily point back to the beginning. Other times, a queue might have a ton of old messages, and a consumer just wants to process new stuff.

With these new methods, you just call `consumer.seek_to_beginning()`. The consumer pauses, checks its subscription, and updates the offset reset strategy to either 'earliest' or 'latest'. The next time it fetches data, the broker will start sending records from the new start or end point. It makes the API way simpler to use for common stream tasks.




### 3.1.3 Acceptance Criteria



✓ When you call `seek_to_beginning()` without anything else, the consumer resets all its partitions to the oldest offsets.
✓ When you pass specific `TopicPartition` objects to `seek_to_beginning()`, only those partitions get reset.
✓ When you call `seek_to_end()`, the consumer gets rid of any buffered records for those partitions and updates its next request to only grab new messages.
✓ The consumer has to wait for `ensure_partitions_assigned()` on the group coordinator to finish before it changes any offset state.
✓ The system should throw a `TypeError` if you pass in anything other than a `TopicPartition` object.
✓ The system should raise an `IllegalStateError` if you try to seek on a partition that the consumer doesn't have.




### 3.1.4 Edge Cases



- **Weird inputs**: People might accidentally pass strings, numbers, or dicts into the seek methods instead of `TopicPartition` objects.
- **Timing**: A seek method might be called right after the consumer starts, before the group coordinator is done assigning partitions.
- **Error situations**: A user might try to reset an offset for a topic partition that exists, but isn't part of this consumer's current assignment.
- **Speed**: Seeking gets rid of buffered messages. If you call it a lot, it could waste network bandwidth as the fetcher throws away unread data over and over.




### 3.1.5 Initial Prompt



You're a Python backend dev working on `aio-libs/aiokafka`, an asyncio client for Apache Kafka. You need to add two new methods to the `AIOKafkaConsumer` class in `aiokafka/consumer.py`: `seek_to_beginning` and `seek_to_end`.

Right now, it's not easy for devs to rewind their position to the oldest message or skip to the newest one. They need these methods so they can reset their fetch offsets with one function call.

Here's what you need to do:

1. Make both methods Python coroutines (use the `@asyncio.coroutine` decorator to fit in with the existing code).
2. The functions should take any number of arguments (`*partitions`). If there are no arguments, reset everything by defaulting to all the assigned partitions using `self._subscription.assigned_partitions()`.
3. Before changing anything, be sure the consumer actually has its partitions assigned by calling `yield from self._coordinator.ensure_partitions_assigned()`. If this method isn't in `BaseCoordinator` within `aiokafka/group_coordinator.py`, add it so it triggers `ensure_active_group`.
4. Go through the target partitions. Update their reset strategy using `self._subscription.need_offset_reset()`. Use `OffsetResetStrategy.EARLIEST` for the beginning seek and `OffsetResetStrategy.LATEST` for the end seek.
5. Lastly, update the fetch positions in the background fetcher by calling `yield from self._fetcher.update_fetch_positions(partitions)`.

For error handling:
- Check the types of the `*partitions`. If anything isn't a `TopicPartition`, throw a `TypeError` right away.
- If the user tries to seek a partition that isn't in `self._subscription.assigned_partitions()`, raise an `IllegalStateError`. You'll need to add this error to `aiokafka/errors.py`.

For testing, write unit tests in `tests/test_consumer.py`. Create `test_consumer_seek_to_beginning` and `test_consumer_seek_to_end` to check that the consumer actually goes to the right offsets (send some test messages, seek, and be sure that `getone()` returns the messages you expect). Also, add tests like `test_consumer_seek_type_errors` and `test_consumer_seek_on_unassigned` to make sure your exceptions are thrown correctly.
