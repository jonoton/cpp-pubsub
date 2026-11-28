---
layout: default
---

[< Previous: Basic Usage](./basic-usage.html) | [🏠 Home](./) | [Next: Architecture & Examples >](./architecture-and-examples.html)
<hr>

# Advanced Usage

While `try_receive()` is great for manual polling, `cpp-pubsub` provides powerful abstractions for efficient asynchronous multiplexing over multiple topics.

## High-Performance Publishing

By default, calling `broker.Publish("topic", message)` requires a hash map lookup and a mutex lock to find the correct topic inside the broker. For high-frequency publishers, this overhead can become a bottleneck.

To bypass the broker lookup entirely, you can create a dedicated `Publisher` object. This object holds a direct reference to the underlying topic.

```cpp
// 1. Create a dedicated publisher for a specific topic
auto publisher = broker.CreatePublisher<std::string>("system_events");

// 2. Publish messages directly (no hash map lookup, no broker lock)
for (int i = 0; i < 10000; ++i) {
    publisher.Publish("Fast message " + std::to_string(i));
}
```

This approach is highly recommended when you need to publish many messages in a tight loop.

## Move-Only Types & Move Semantics

`cpp-pubsub` fully supports move-only message types (such as `std::unique_ptr<T>`) through optimized rvalue reference (`T&&`) overloads on both `Publish` and the subscriber's internal `push`.

When publishing a move-only type, ensure you use `std::move` when calling `Publish`:

```cpp
#include "cpppubsub.hpp"
#include <memory>
#include <iostream>

int main() {
    cpppubsub::PubSub broker;

    // 1. Subscribe with a move-only type
    auto sub = broker.Subscribe<std::unique_ptr<int>>("move_only_topic");

    // 2. Publish a unique_ptr by moving it
    auto ptr = std::make_unique<int>(42);
    broker.Publish("move_only_topic", std::move(ptr));

    // 3. Receive the message (takes ownership of the pointer)
    if (auto msg = sub->try_receive()) {
        std::cout << "Received value: " << **msg << std::endl;
    }

    return 0;
}
```

### Move-Only Types with `Selector` and `Worker`

Callbacks registered in `Selector::Add` and `Worker::AddSubscription` are fully templated. If your topic contains move-only types, you can define your callback to accept the parameter **by value** (e.g., `T` or `std::unique_ptr<T>`). This will automatically transfer full, exclusive ownership of the resource directly into your callback:

```cpp
auto sub = broker.Subscribe<std::unique_ptr<int>>("move_only_topic");

cpppubsub::Selector selector;
selector.Add<std::unique_ptr<int>>(sub, [](std::unique_ptr<int> ptr) {
    // We now have full ownership of the unique_ptr!
    std::cout << "Asynchronously processed pointer: " << *ptr << std::endl;
});
```

### Multi-Subscriber Distribution & Cloneable Move-Only Types

Because move-only types (like `std::unique_ptr<T>`) represent exclusive ownership of a resource, they can only be published to a **single active subscriber** by default. Attempting to publish a non-cloneable move-only type to a topic with multiple subscribers will throw a `std::runtime_error` to prevent silent resource sharing and compilation/runtime bugs.

However, if you need to broadcast a move-only type to multiple subscribers, you can make the type cloneable by providing a cloning mechanism. `cpp-pubsub` automatically detects if the type is cloneable using two approaches:

1. **Implement a `.clone() const` method:**
   If your custom class defines a `clone()` member function that returns a copy of itself, `cpp-pubsub` will automatically detect and call it.
   ```cpp
   struct CustomJob {
       int id;
       CustomJob(const CustomJob&) = delete;
       CustomJob(CustomJob&&) = default;

       CustomJob clone() const { return CustomJob{id}; }
   };
   ```

2. **Specialize the `cpppubsub::Cloner` template:**
   If you are working with third-party types (like `std::unique_ptr`) or types you cannot modify, you can specialize the `cpppubsub::Cloner` struct template inside the `cpppubsub` namespace:
   ```cpp
   namespace cpppubsub {
       template <>
       struct Cloner<SpecializedMoveOnly> {
           static SpecializedMoveOnly perform(const SpecializedMoveOnly& val) {
               return SpecializedMoveOnly{val.val};
           }
       };
   }
   ```

When multiple subscribers are present, `cpp-pubsub` uses the `Cloner` mechanism to perform copies/clones for all but the last subscriber, and performs a zero-overhead **direct move** into the final subscriber, optimizing both safety and performance.


## Background Worker

For asynchronous background processing, you can use the `Worker` class. A `Worker` spawns a dedicated background thread that efficiently sleeps and wakes up immediately whenever messages arrive on any of its subscriptions.

**Note for Windows Users:** For optimal performance, limit each `Worker` to a maximum of 63 subscriptions. `WaitForMultipleObjects` accepts at most 64 handles and one slot is reserved for the selector's internal wakeup event. Exceeding this limit invokes the Windows Thread Pool API fallback, which carries higher latency. If you have hundreds of subscriptions, distribute them across multiple `Worker` instances.

```cpp
#include "cpppubsub.hpp"
#include <iostream>
#include <string>

int main() {
    cpppubsub::PubSub broker;
    auto sub = broker.Subscribe<std::string>("system_events");

    // Initialize a Worker
    cpppubsub::Worker worker;

    // Add subscriptions and their associated callbacks
    worker.AddSubscription<std::string>(sub, [](const std::string& msg) {
        std::cout << "[Background] Processed: " << msg << "\n";
    });

    // Optional: Set a recurring tick callback.
    // The timeout (default 50ms) is the maximum time the worker waits for
    // messages; the tick runs after every wait, whether or not messages arrived.
    worker.SetTickCallback(std::chrono::milliseconds(500), []() {
        std::cout << "[Background] Worker tick...\n";
    });

    // Optional: Handle exceptions thrown from subscription or tick callbacks.
    worker.SetErrorHandler([](const std::exception_ptr& ep) {
        try { std::rethrow_exception(ep); }
        catch (const std::exception& e) { std::cerr << "Worker error: " << e.what() << "\n"; }
    });

    // Start the background thread
    worker.Start();

    // Publish messages from the main thread
    broker.Publish("system_events", std::string("Hello from Main!"));

    // ...

    // Stop wakes the background thread immediately and blocks until it exits.
    // (The destructor also calls Stop().)
    worker.Stop();
    return 0;
}
```

### Worker Behavior Details

- **Tick timing:** The tick callback runs after each wait cycle, so it fires at most every `timeout` and also right after messages are processed. It is not a precise timer.
- **Exception safety:** Exceptions thrown from subscription callbacks or the tick callback are caught so they never terminate the background thread. If an error handler is set via `SetErrorHandler`, it receives the `std::exception_ptr`; otherwise the exception is swallowed. Exceptions thrown by the error handler itself are also swallowed. Processing continues with the next message.
- **Immediate shutdown:** `Stop()` signals the internal selector's wakeup channel, so it returns promptly even with a long tick timeout. Calling `Stop()` from inside a worker callback is safe: the thread is detached instead of joined.
- **Idempotent & restartable:** Calling `Start()` on a running worker, or `Stop()` on a stopped one, is a no-op. A stopped worker can be started again.

## Manual Multiplexing with `Selector`

If you already have your own event loop or thread and do not want to spawn a new one with `Worker`, you can manually multiplex multiple subscribers natively using the `Selector` class.

The `Selector` is highly optimized: it does not use a spin-lock. Instead, it waits on native OS events until a message arrives.

> [!WARNING]
> **Callback Lifetimes:** Callbacks registered via `Selector::Add` are captured by value. Ensure that any objects referenced by the callback outlive the `Selector` or the corresponding `Subscriber` to avoid dangling references and undefined behavior.

> [!NOTE]
> **Safety & Robustness Built-in:**
> - **No Deadlocks or Busy Loops:** The `Selector` automatically pre-checks and evicts destroyed **or closed** subscribers on every `WaitFor` call, avoiding deadlocks or CPU busy loops. Pipe file descriptors are kept alive until the selector is done with them, so destroying a subscriber while another thread is polling is safe. On Linux/macOS, it cleanly handles `POLLERR`, `POLLHUP`, and `POLLNVAL` events.
> - **Fair Processing:** Each wakeup processes at most 100 messages per subscriber before moving on, so one busy topic cannot starve the others.
> - **Fair Polling:** On Windows, it safely handles multiple concurrent event signals fairly to prevent starving other subscribers, and implements proper cleanup if fallback thread pool registration fails.
> - **Thread-Safe Workers:** The `Worker` background class is fully thread-safe. Changes to timeouts or tick callbacks (via `SetTickCallback`) are guarded by mutexes to prevent concurrent read/write race conditions.
> - **Timeout Rounding & Clamping:** Small sub-millisecond positive wait timeouts are rounded up to `1ms` to prevent zero-timeout high-CPU busy-wait loops. A zero timeout polls without waiting, and a negative timeout waits indefinitely (until a message arrives or `Wakeup()` is called). Extremely large timeouts (e.g. `std::chrono::hours::max()`) are safely clamped to prevent duration cast and integer overflows.

**Note for Windows Users:** Just like `Worker`, a `Selector` on Windows performs optimally when tracking 63 or fewer subscriptions (one of the 64 `WaitForMultipleObjects` slots is used by the wakeup event). Exceeding that triggers a Thread Pool API fallback, which introduces higher overhead.

```cpp
std::atomic<bool> keep_running{true};

std::thread custom_worker([&]() {
    cpppubsub::Selector selector;
    
    selector.Add<std::string>(sub1, [](const std::string& msg) {
        std::cout << "Sub 1: " << msg << "\n";
    });
    selector.Add<int>(sub2, [](const int& msg) {
        std::cout << "Sub 2: " << msg << "\n";
    });

    while (keep_running) {
        // Blocks for up to 100ms waiting for messages on ANY subscriber.
        // If a message arrives, the associated callback is executed.
        // Returns true if any events were processed, false if it timed out.
        bool processed = selector.WaitFor(std::chrono::milliseconds(100));

        if (!processed) {
            // No messages arrived within 100ms.
            // You can safely do other background work here!
        }
    }
});

// ... later, when shutting down ...
keep_running = false;
custom_worker.join();
```

### Waking and Inspecting a `Selector`

- **`Wakeup()`:** Thread-safe; interrupts a `WaitFor` call that is blocked in another thread. Useful for prompt shutdown when using long or indefinite timeouts. A wakeup on its own does not count as processed, so `WaitFor` returns `false` unless messages were also handled.
- **`TargetCount()`:** Returns the number of subscribers currently tracked. Destroyed or closed subscribers are removed during the next `WaitFor` call.

```cpp
// Thread A
while (keep_running) {
    selector.WaitFor(std::chrono::milliseconds(-1));  // wait indefinitely
}

// Thread B
keep_running = false;
selector.Wakeup();  // Thread A returns from WaitFor right away
```

> [!NOTE]
> Once a subscriber is closed, the `Selector` stops delivering its messages after the current wakeup. If you need every queued message, drain the subscriber with `try_receive()` after closing it.

---
[< Previous: Basic Usage](./basic-usage.html) | [🏠 Home](./) | [Next: Architecture & Examples >](./architecture-and-examples.html)
