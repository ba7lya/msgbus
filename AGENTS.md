# Project notes (ba7lya.msgbus)

Durable rules for this repository. The README explains the design; `CMakePresets.json` and
`.github/workflows/ci.yml` are the executable versions of the build and CI rules below.

## What it is

An in-process message bus, C++23, built as a static library with a pimpl (`msgbus::impl` lives in
`src/msgbus.cxx`). The core needs nothing but the standard library; spdlog belongs to the optional trace.

## Build and test

```console
cmake --preset win-msvc-2026-x64            # or linux-gcc-x64, linux-clang-x64
cmake --build --preset win-msvc-2026-x64-dbg
ctest --preset win-msvc-2026-x64-test -C Debug
```

- Optional trees: `-Dba7lya.msgbus_BUILD_TEST=ON`, `-Dba7lya.msgbus_BUILD_EXAMPLE=ON`,
  `-Dba7lya.msgbus_BUILD_BENCHMARK=ON`.
- `-Dba7lya.msgbus_BUILD_WERROR=ON` turns the `/W4` or `-Wall -Wextra` baseline into errors.
- Sanitizer presets are `<family>-<arch>-{asan,tsan,ubsan}`, built or tested only; their flags never reach
  the installed package.

## Layout and layering

- `include/` is the public API: flat headers that include one another by bare filename, and each must
  compile alone (`-I include` plus the dependency it declares).
- `src/` is the implementation: it may include `include/`, never the reverse, and nothing under `src/` is
  installed.
- `msgbus` is the concrete class, `subscription` a handle bound to it, and the components (`publisher`,
  `subscriber`, `adapter`) are composition over `msgbus&`, not subclasses.
- A new public header also goes into `MSGBUS_PUBLIC_HEADERS` in `CMakeLists.txt`, or the install and the
  CI header check miss it.
- `logger.hxx` is the one public header with a dependency: it needs `ba7lya::msgbus_trace`, while a program
  that never includes it never needs spdlog.

## Tests

- `tests/ut/` holds the unit suite (one file per unit, may include `src/`); `tests/integration/` puts
  components over a real bus through the public API only. Both register with CTest via
  `gtest_discover_tests`.
- Deterministic: no sleeps, no fixed ports, no wall-clock waits. The bus's own barriers (`flush`,
  `drain_executor`) are the waits. Suites and cases are snake_case.
- `tests/consumer/` is a downstream program built against an installed prefix in CI;
  `-DCONSUMER_WITH_TRACE=ON` adds the program that includes `logger.hxx`.

## Dependencies

- `vcpkg.json` pins every port version by `builtin-baseline`, and `ci.yml`'s `VCPKG_COMMIT` must name the
  same commit -- regular CI fails otherwise.
- Move both with `thirdparty/update_vcpkg.ps1`, then commit `vcpkg.json`, `ci.yml` and the
  `thirdparty/vcpkg` pointer together. Nightly is the only place that deliberately does not use the pin.

## Commits and formatting

- Commit subjects: `[type] summary`, with types feat / fix / refactor / perf / docs / test / build / chore /
  style. No scope parentheses, no agent attribution.
- One logical change per commit; run `clang-format -i --style=file` (LLVM 23) on every touched source.
- LF endings everywhere; an SPDX MIT header on every source file and every CMake file.

## CI

- `ci.yml`: Windows MSVC 2022/2026, Linux GCC 14-16 and Clang 21-23, Debug and Release in every entry,
  sanitizers on the newest compiler of each family; the plain GCC Debug entry also installs the package,
  builds and runs the consumer, and compiles every public header on its own.
- clang-tidy's baseline is empty: every check the configuration enables is at zero, and CI fails the job
  on any warning. A deliberate exception gets a `NOLINT` with the reason, not a silent disable.
- `nightly.yml` rebuilds against vcpkg's default branch; it deliberately does not use `VCPKG_COMMIT`.
