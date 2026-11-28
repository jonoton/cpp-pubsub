---
layout: default
---

[🏠 Home](./) | [Next: Basic Usage >](./basic-usage.html)
<hr>

# Getting Started

To use `cpp-pubsub`, simply include the `cpppubsub.hpp` header in your project. Since it is a header-only library, there is no separate compilation step required for the library itself.

## Integration

You can integrate `cpp-pubsub` into your project in several different ways, depending on your build system and preferences.

### 1. CMake: `FetchContent` (Recommended)

You can have CMake automatically download and integrate `cpp-pubsub` during configuration using `FetchContent`. This ensures you are always using a specific version and avoids manual submodule management.

```cmake
include(FetchContent)
FetchContent_Declare(
  cpppubsub
  GIT_REPOSITORY https://github.com/jonoton/cpp-pubsub.git
  GIT_TAG main # You can replace 'main' with a specific release tag
)
FetchContent_MakeAvailable(cpppubsub)

add_executable(my_app main.cpp)
target_link_libraries(my_app PRIVATE cpppubsub::cpppubsub)
```

### 2. CMake: `add_subdirectory`

If you prefer to include `cpp-pubsub` as a Git submodule or just copy the repository directly into your project's vendor directory:

```bash
git submodule add https://github.com/jonoton/cpp-pubsub.git vendor/cpppubsub
```

Then in your `CMakeLists.txt`:

```cmake
add_subdirectory(vendor/cpppubsub)

add_executable(my_app main.cpp)
target_link_libraries(my_app PRIVATE cpppubsub::cpppubsub)
```

### 3. Direct Header Inclusion

Since it's a single header, the simplest approach for small projects is to just copy `cpppubsub.hpp` directly into your source tree and include it.

```cpp
// main.cpp
#include "cpppubsub.hpp"

int main() {
    cpppubsub::PubSub broker;
    return 0;
}
```

Compile it directly (ensure you enable C++17 and link `pthread` on Linux):
```bash
g++ -std=c++17 -pthread main.cpp -o my_app
```

## CMake Options

| Option | Default | Description |
|---|---|---|
| `CPPPUBSUB_BUILD_EXAMPLES` | `ON` when top-level, `OFF` otherwise | Build the programs in `examples/`. |
| `CPPPUBSUB_BUILD_TESTS` | `ON` when top-level, `OFF` otherwise | Build the Google Test suite (downloads GoogleTest v1.18.0 via `FetchContent`). |

When `cpp-pubsub` is pulled in via `FetchContent` or `add_subdirectory`, neither examples nor tests are built unless you turn them on. The `cpppubsub::cpppubsub` target requires C++17 and links `Threads::Threads` automatically; on Windows it also defines `NOMINMAX`.

## Checking the Version

The library version is available both at compile time and at runtime:

```cpp
#include "cpppubsub.hpp"
#include <iostream>

static_assert(cpppubsub::VERSION_MAJOR >= 1, "cpp-pubsub 1.x or newer required");

int main() {
    std::cout << "cpp-pubsub " << cpppubsub::version() << "\n";  // e.g. "1.8.0"
}
```

See `examples/version_check.cpp` for a runnable version.

---
[🏠 Home](./) | [Next: Basic Usage >](./basic-usage.html)
