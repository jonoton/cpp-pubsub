---
layout: default
---

[< Previous: Getting Started](./getting-started.html) | [🏠 Home](./) | [Next: Advanced Usage >](./advanced-usage.html)
<hr>

# Basic Usage

Using `cpp-pubsub` is extremely straightforward. The central coordinator is the `cpppubsub::PubSub` broker, which manages all topics and subscriptions.

## Publishing and Subscribing

Here is a simple example demonstrating how to create a broker, subscribe to a topic, publish a message, and receive it:

```cpp
#include "cpppubsub.hpp"
#include <iostream>
#include <string>

int main() {
    // 1. Create the broker
    cpppubsub::PubSub broker;

    // 2. Subscribe to a topic (returns a shared_ptr to a Subscriber)
    auto sub = broker.Subscribe<std::string>("system_events");

    // 3. Publish a message to the topic
    broker.Publish("system_events", std::string("Initialization complete."));

    // 4. Receive messages non-blockingly
    while (auto msg = sub->try_receive()) {
        std::cout << "Received: " << *msg << std::endl;
    }

    return 0;
}
```

> [!IMPORTANT]
> **Message types must match exactly.** A topic's type is fixed by the first `Subscribe`, `Publish`, or `CreatePublisher` call that creates it. Using a different type for the same topic name throws `std::invalid_argument("Type mismatch on topic: ...")`.

As a convenience, C strings (string literals, `const char*`, `char*` and `char` arrays) passed to `broker.Publish` are always published as `std::string`, so `broker.Publish("system_events", "text")` delivers to `Subscribe<std::string>("system_events")` subscribers. Publishing a null `const char*`/`char*` throws `std::invalid_argument`.

Publishing an lvalue copies it (the original is left untouched); publishing an rvalue (e.g. `std::move(msg)` or a temporary) moves it into the subscriber queue.

> **Note:** For high-frequency publishing scenarios, see [Advanced Usage: High-Performance Publishing](./advanced-usage.html#high-performance-publishing) to learn how to bypass internal broker lookups.

## Queue Capacities & Overflow Policies

**Memory Safety Built-In:** The library correctly handles C++ smart pointers (like `std::shared_ptr`). When messages are discarded due to overflow policies or when a subscriber is destroyed, the library automatically cleans up the dropped data, fully respecting reference counts and preventing memory leaks.

By default, each subscriber has an internal queue capacity of `1000` messages. If the queue fills up because the subscriber is reading too slowly, the publisher will be **blocked** until space frees up to prevent memory exhaustion.

You can customize the maximum capacity and the overflow behavior when subscribing by providing a `cpppubsub::OverflowPolicy`.

```cpp
// Allow up to 5000 messages, and drop the oldest message if the queue fills up
auto sub = broker.Subscribe<std::string>("fast_topic", 5000, cpppubsub::OverflowPolicy::DropOldest);
```

> [!IMPORTANT]
> The subscriber capacity **must be greater than 0**. If you pass `0` as the capacity, `Subscribe` will throw a `std::invalid_argument` exception.

### Available Policies

- **`cpppubsub::OverflowPolicy::Block` (Default):** Pauses the publisher thread until space becomes available (or until the subscriber is closed). Use this when you cannot afford to drop messages. A blocked publisher does not hold the topic lock, so other threads can still subscribe to the topic in the meantime.
- **`cpppubsub::OverflowPolicy::DropOldest`:** Discards the oldest unread message in the subscriber's queue to make room for the new one. Use this for high-frequency topics where only the latest data matters (e.g., sensor telemetry).
- **`cpppubsub::OverflowPolicy::DropNewest`:** Discards the incoming published message if the queue is full. Use this when you want to protect the publisher but keep the oldest pending data.

## Closing a Subscriber

A subscriber can be closed explicitly with `close()`. After closing:

- New messages pushed to it are silently discarded.
- Any publisher blocked on it (via `OverflowPolicy::Block`) is released immediately.
- A `Selector` or `Worker` monitoring it is woken and evicts it from its watch list.
- Messages already in the queue can still be drained with `try_receive()`.

```cpp
sub->close();
bool closed = sub->is_closed();   // true

// Drain anything that arrived before close()
while (auto msg = sub->try_receive()) { /* ... */ }
```

The subscriber is also closed automatically when it is destroyed.

## Explicit Unsubscribe & Topic Lifecycle

While `cpp-pubsub` features robust automatic subscriber cleanup during subsequent publish cycles via `std::weak_ptr`, you can also manage subscriber and topic lifecycles explicitly.

### Explicit Unsubscribe
To immediately disconnect a subscriber and stop it from receiving new messages without waiting for it to go out of scope, use the `Unsubscribe` method:

```cpp
// Unsubscribe the subscriber from the topic
broker.Unsubscribe<std::string>("system_events", sub);
```

`Unsubscribe` only detaches the subscriber from the topic; it does not close it, so already-queued messages remain readable. If the topic does not exist or the type does not match, the call is a no-op.

### Explicit Topic Removal
You can explicitly remove a topic from the broker, which deletes the topic mapping and frees resources. Any existing subscribers for that topic will be disconnected from future publications on that topic name. Existing `Publisher` objects keep a reference to the old topic and will keep delivering to its remaining subscribers, but not to subscribers created afterwards (a new `Subscribe` creates a fresh topic):

```cpp
// Remove a specific topic
broker.RemoveTopic("system_events");

// Clear all topics from the broker
broker.ClearTopics();
```

---
[< Previous: Getting Started](./getting-started.html) | [🏠 Home](./) | [Next: Advanced Usage >](./advanced-usage.html)
