# When developing beside the SDK, its vcpkg checkout can supply the toolchain.
ifeq ($(wildcard $(VCPKG_ROOT)/scripts/buildsystems/vcpkg.cmake),)
VCPKG_ROOT := $(abspath ../vgi-c++/vcpkg)
endif
TOOLCHAIN := $(VCPKG_ROOT)/scripts/buildsystems/vcpkg.cmake
CMAKE := uv run --with cmake==4.2.3 cmake
DUCKDB := uv run --with duckdb==2.0.1 python
CMAKE_FLAGS ?=
JOBS ?= 6

.PHONY: build check package lint sanitize
build:
	@test -f "$(TOOLCHAIN)" || { echo "Set VCPKG_ROOT to a vcpkg checkout (see README.md)"; exit 1; }
	$(CMAKE) -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
	  -DCMAKE_TOOLCHAIN_FILE="$(TOOLCHAIN)" $(CMAKE_FLAGS)
	$(CMAKE) --build build --parallel $(JOBS)

check: build
	uv run --with cmake==4.2.3 ctest --test-dir build --output-on-failure
	$(DUCKDB) tests/sql.py

lint: build
	uvx --python 3.12 --prerelease=allow --with haybarn==2.0.1rc3 --from vgi-lint-check==2.10.0 \
	  vgi-lint lint --catalog kdb --as kdb --no-spatial --no-check-links --execute

package: check
	$(DUCKDB) scripts/package.py

sanitize: build
	$(CMAKE) -S . -B build-sanitize -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo \
	  -DCMAKE_TOOLCHAIN_FILE="$(TOOLCHAIN)" \
	  -DVCPKG_INSTALLED_DIR="$(CURDIR)/build/vcpkg_installed" -DVCPKG_MANIFEST_INSTALL=OFF \
	  -DFETCHCONTENT_SOURCE_DIR_SDK="$(CURDIR)/build/_deps/sdk-src" \
	  -DFETCHCONTENT_SOURCE_DIR_RPC="$(CURDIR)/build/_deps/rpc-src" \
	  -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer"
	$(CMAKE) --build build-sanitize --target kdb-tests kdb-plan-tests --parallel $(JOBS)
	UBSAN_OPTIONS=halt_on_error=1 ./build-sanitize/kdb-tests
	UBSAN_OPTIONS=halt_on_error=1 ./build-sanitize/kdb-plan-tests
