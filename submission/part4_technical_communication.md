## Task 4.1: Scenario Response

I picked PR 193, **Added `seek_to_beginning` and `seek_to_end` API**, because it adds a super useful feature that directly affects how backend developers build data stream pipelines. The other PRs were mostly about internal protocol improvements or tricky byte parsing. But this one neatly expands the API and checks the system states carefully. It's a nice mix of async Python and solid backend checks.

I've built event-driven microservices using Python's `asyncio` with message brokers like Kafka. I've run into the exact issue this PR fixes: needing to rewind consumers to replay old data or skip past outdated queues. I know async stuff, the `kafka-python` library, and the quirks of non-blocking I/O, so I got the feature's design right away. Knowing the consumer has to sync partition alignment with the group coordinator makes sense with my experience in distributed systems.

The main coding problem I see for an LLM making this code is getting the async state sync right without blocking. Specifically, injecting the `ensure_partitions_assigned()` coroutine without causing deadlocks, and handling the `TopicPartition` assignments cleanly. Changing consumer offsets while fetchers are pulling data can cause race conditions.

To handle this, my prompt pushes for strict structure and clear error handling. I told it to use defensive coding, check data types first, and yield to the coordinator's assignment subroutine *before* changing any pointers. By setting clear limits and asking for tests to catch `IllegalStateError` exceptions, the code should run predictably even in bad situations.
