# cpp-pubsub

`cpp-pubsub` is a fast, lightweight, and thread-safe header-only C++17 library for Publish-Subscribe messaging.

## Features
- **Header-Only:** Simply include `cpppubsub.hpp` in your project.
- **Thread-Safe by Design:** Uses standard C++ primitives (`<mutex>`, `<condition_variable>`) to guarantee safe multi-threaded dispatching. Multiple publishers and subscribers can operate simultaneously without data races.
- **Robust Memory Management & Safety:** Deep integration with C++ smart pointers guarantees memory safety. The broker safely manages `Subscriber` lifecycles and strictly respects `std::shared_ptr` reference counts to prevent memory leaks even when unread messages are dropped from full queues.
- **Move Semantics & Move-Only Types:** Native support for move-only message types (such as `std::unique_ptr<T>`) via optimized rvalue reference overloads.
- **Explicit Lifecycle Control:** Explicitly disconnect subscribers (`Unsubscribe`) or remove/clear topics (`RemoveTopic`, `ClearTopics`) when you need manual lifecycle control.
- **Background Workers & Selector:** Includes a robust, hardened `Worker` and `Selector` system for high-performance, asynchronous background multiplexing across multiple topics without spin-locking. `Worker` catches exceptions thrown from callbacks (routing them to an optional error handler) and `Stop()` wakes the background thread immediately.
- **High-Performance Publishers:** Create dedicated `Publisher` objects that bypass internal map lookups and locks for maximum throughput.
- **Type-Safe Topics:** Topics and subscribers strictly enforce the type of the messages being passed, validating capacities (> 0) on creation.
- **Versioned:** Query the library version at compile time (`cpppubsub::VERSION_MAJOR/MINOR/PATCH`) or at runtime (`cpppubsub::version()`).

## Integration

You can easily integrate this into your project via CMake's `add_subdirectory` or `FetchContent`. The target `cpppubsub::cpppubsub` is an `INTERFACE` library.

### FetchContent

```cmake
include(FetchContent)
FetchContent_Declare(
  cpppubsub
  GIT_REPOSITORY https://github.com/jonoton/cpp-pubsub.git
  GIT_TAG main
)
FetchContent_MakeAvailable(cpppubsub)

target_link_libraries(your_target PRIVATE cpppubsub::cpppubsub)
```

### Add Subdirectory

Alternatively, if you cloned the repository locally as a submodule:
```cmake
add_subdirectory(path/to/cpppubsub)

target_link_libraries(your_target PRIVATE cpppubsub::cpppubsub)
```

## Quick Start

```cpp
#include "cpppubsub.hpp"
#include <iostream>
#include <string>

int main() {
    cpppubsub::PubSub broker;

    // 1. Subscribe to a topic
    auto sub = broker.Subscribe<std::string>("system_events");

    // 2. Publish to the topic (string literals are published as std::string)
    broker.Publish("system_events", "Hello World!");

    // 3. Receive the message
    if (auto msg = sub->try_receive()) {
        std::cout << "Received: " << *msg << std::endl;
    }

    return 0;
}
```

## Documentation
For full API documentation and advanced usage (like the `Worker` class), please refer to our [GitHub Pages Documentation Site](https://jonoton.github.io/cpp-pubsub/).

## Examples
Check out the `examples/` directory for full compilable examples demonstrating:
- Basic multi-threaded publish/subscribe (`basic_pubsub.cpp`)
- Worker multiplexing (`worker_pubsub.cpp`)
- Structured event loops and multi-topic coordination (`advanced_pubsub.cpp`)
- Printing the library version (`version_check.cpp`)

## Building and Testing
When `cpp-pubsub` is the top-level CMake project, both the examples and the Google Test unit tests are built by default. When consumed via `FetchContent` or `add_subdirectory`, both are off by default. Control them with `CPPPUBSUB_BUILD_EXAMPLES` and `CPPPUBSUB_BUILD_TESTS` (e.g. `-DCPPPUBSUB_BUILD_TESTS=OFF` to skip downloading GoogleTest).

```bash
mkdir build && cd build
cmake ..
cmake --build .

# Run the tests
ctest --output-on-failure

# Run an example
./advanced_pubsub
```
