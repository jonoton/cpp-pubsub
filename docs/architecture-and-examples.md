---
layout: default
---

[< Previous: Advanced Usage](./advanced-usage.html) | [🏠 Home](./)
<hr>

# Architecture & Under the Hood

`cpp-pubsub` is explicitly designed for high performance, low latency, and zero-headache memory management across threads.

### OS-Level Events for Efficient Multiplexing
Instead of relying on CPU-heavy spinlocking or basic condition variables for `Selector` multiplexing, `cpp-pubsub` uses highly optimized OS-native handles:
- **POSIX:** Uses anonymous `pipe` and `poll`.
- **Windows:** Uses `CreateEvent` and `WaitForMultipleObjects`. *(Note: Waiting on more than 64 handles, i.e. more than 63 subscriptions plus the internal wakeup event, dynamically falls back to the Windows Thread Pool API (`RegisterWaitForSingleObject`) to avoid busy-waiting, though this introduces additional latency. For best performance on Windows, keep each `Selector` to 63 subscriptions or fewer).*

This allows the `Selector` and `Worker` to sleep natively and wake instantly when a message arrives on *any* monitored topic, ensuring minimal CPU usage while idle.

Additional details:
- **Wakeup channel:** Each `Selector` owns its own wakeup pipe (POSIX) or auto-reset event (Windows) that is always part of the wait set. `Selector::Wakeup()` and `Worker::Stop()` signal it to interrupt a blocking wait right away. On Windows this uses one of the 64 `WaitForMultipleObjects` slots, leaving 63 for subscriptions before the fallback kicks in.
- **Non-blocking, close-on-exec pipes:** On POSIX, all pipes are created non-blocking and with `O_CLOEXEC` (via `pipe2` on Linux, `fcntl` elsewhere), so they never block a publisher and do not leak into child processes started with `exec`.
- **Edge-triggered signaling:** A subscriber only writes to its pipe when its queue goes from empty to non-empty, and `try_receive()` drains the pipe once the queue is empty. This keeps syscalls to a minimum under heavy load.
- **Safe teardown:** The selector holds a shared reference to each subscriber's pipe/event handle, so the file descriptors stay valid even if the subscriber is destroyed while another thread is polling. Destroyed or closed subscribers are evicted on the next `WaitFor`.

### Automatic Cleanup & Robust Memory Management
The broker tracks subscribers internally using `std::weak_ptr`. When your `Subscriber` object goes out of scope and is destroyed, the broker automatically cleans up the dead subscription during its next publish cycle. You never have to manually "unsubscribe"!

**Zero-Leak Message Queues:** `cpp-pubsub` is deeply integrated with C++ smart pointers. If you publish a `std::shared_ptr<T>` as a message, and that message is dropped from a subscriber's queue (e.g., due to the `DropOldest` policy or because the subscriber is destroyed), its reference count is automatically and safely decremented. You don't have to worry about memory leaks from unread messages!

### Strict Type Safety
Topics strictly enforce type-matching. Because `cpp-pubsub` uses template types combined with `std::dynamic_pointer_cast` internally, attempting to subscribe, publish, or create a publisher for an existing topic with the wrong data type will throw a `std::invalid_argument` exception.

### Exception Reference

| Situation | Exception |
|---|---|
| Subscribing with capacity `0` | `std::invalid_argument` |
| Topic used with a different message type | `std::invalid_argument` |
| Publishing a null `const char*` / `char*` | `std::invalid_argument` |
| Publishing a non-cloneable move-only type to more than one subscriber | `std::runtime_error` |
| OS pipe/event creation fails | `std::runtime_error` |

---

# Examples & Testing

We provide complete, compilable examples in the `examples` directory of the repository to demonstrate the API in real-world scenarios:

- **`basic_pubsub.cpp`:** Demonstrates multi-threaded publish/subscribe between producer and consumer threads.
- **`advanced_pubsub.cpp`:** Demonstrates sensor systems, structured event loops, and multi-topic coordination.
- **`worker_pubsub.cpp`:** Demonstrates the `Worker` multiplexing mechanics with multiple topics.
- **`version_check.cpp`:** Prints the library version via `cpppubsub::version()`.

### Building and Running the Examples

The examples are built by default. To compile and run them from the project root:

```bash
mkdir build && cd build
cmake ..
cmake --build .

# Run the basic example
./basic_pubsub

# Run the advanced example
./advanced_pubsub

# Run the worker example
./worker_pubsub

# Print the library version
./version_check
```

Examples are built automatically when `cpp-pubsub` is the top-level project. Pass `-DCPPPUBSUB_BUILD_EXAMPLES=OFF` to skip them.

### Running the Unit Tests

`cpp-pubsub` includes a suite of unit tests powered by Google Test (v1.18.0, fetched automatically via `FetchContent`). Tests are built by default when `cpp-pubsub` is the top-level project; pass `-DCPPPUBSUB_BUILD_TESTS=OFF` to skip them. To build and run the tests:

```bash
mkdir build && cd build
cmake ..
cmake --build .
ctest --output-on-failure
```

---
[< Previous: Advanced Usage](./advanced-usage.html) | [🏠 Home](./)
