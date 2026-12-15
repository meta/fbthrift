# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Do not call directly, use cmake
#
# Cython requires source files in a specific structure, the structure is
# created as tree of links to the real source files.

import os
import shutil
import sys

import Cython
from Cython.Build import cythonize
from Cython.Compiler import Options
from setuptools import Extension, setup

Options.fast_fail = True

# Configure Cython include path from environment to find dependency .pxd files
# CMake sets CYTHON_INCLUDE_PATH with paths to folly, the other dependencies and
# the build directories
# This is needed for both --api-only and build_ext phases
cython_include_path = os.environ.get("CYTHON_INCLUDE_PATH", "")
# "." goes last, after folly's headers: see _all_cython_includes in
# python/CMakeLists.txt.
include_dirs = [p for p in cython_include_path.split(":") if p] + ["."]

if "--api-only" in sys.argv:
    if include_dirs:
        # Create CompilationOptions with include_path
        # This allows Cython to find folly .pxd files during compilation
        compilation_options = Options.CompilationOptions(
            Options.default_options,
            include_path=include_dirs,
        )
    else:
        compilation_options = None

    # Invoke cython compiler directly instead of calling cythonize().
    # Generating *_api.h files only requires first stage of compilation
    # # from cython source -> cpp source.
    Cython.Compiler.Main.compile(
        "thrift/python/_types.pyx",
        options=compilation_options,
        full_module_name="thrift.python.types",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/python/server/python_async_processor.pyx",
        options=compilation_options,
        full_module_name="thrift.python.server.python_async_processor",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/python/server/request_context.pyx",
        options=compilation_options,
        full_module_name="thrift.python.server.request_context",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/python/server/interceptor/service_interceptor.pyx",
        options=compilation_options,
        full_module_name="thrift.python.server.interceptor.service_interceptor",
        cplus=True,
        language_level=3,
    )
    # Compile server_impl modules (OSS compatibility shim)
    Cython.Compiler.Main.compile(
        "thrift/python/server_impl/python_async_processor.pyx",
        options=compilation_options,
        full_module_name="thrift.python.server_impl.python_async_processor",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/python/server_impl/request_context.pyx",
        options=compilation_options,
        full_module_name="thrift.python.server_impl.request_context",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/python/server_impl/interceptor/service_interceptor.pyx",
        options=compilation_options,
        full_module_name="thrift.python.server_impl.interceptor.service_interceptor",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/py3/_stream.pyx",
        options=compilation_options,
        full_module_name="thrift.py3.stream",
        cplus=True,
        language_level=3,
    )
    # Compile streaming modules to generate *_api.h headers. sink.cpp goes
    # elsewhere, because on a case-insensitive file system it is the C++ source
    # Sink.cpp, which Cython won't overwrite. sink_api.h is written next to it.
    os.makedirs("generated_api", exist_ok=True)
    Cython.Compiler.Main.compile(
        "thrift/python/streaming/sink.pyx",
        options=Options.CompilationOptions(
            compilation_options, output_file="generated_api/sink.cpp"
        ),
        full_module_name="thrift.python.streaming.sink",
        cplus=True,
        language_level=3,
    )
    shutil.copyfile("generated_api/sink_api.h", "thrift/python/streaming/sink_api.h")
    Cython.Compiler.Main.compile(
        "thrift/python/streaming/bidistream.pyx",
        options=compilation_options,
        full_module_name="thrift.python.streaming.bidistream",
        cplus=True,
        language_level=3,
    )
    Cython.Compiler.Main.compile(
        "thrift/python/streaming/py_promise.pyx",
        options=compilation_options,
        full_module_name="thrift.python.streaming.py_promise",
        cplus=True,
        language_level=3,
    )
    # Compile py_bridge module to generate py_bridge_channel_api.h; PySender.cpp
    # includes it, so the header must exist before build_ext compiles the .cpp.
    Cython.Compiler.Main.compile(
        "thrift/python/client/py_bridge/py_bridge_channel.pyx",
        options=compilation_options,
        full_module_name="thrift.python.client.py_bridge.py_bridge_channel",
        cplus=True,
        language_level=3,
    )

else:
    python_lib_idx = sys.argv.index("--libpython")
    python_lib = os.path.splitext(sys.argv[python_lib_idx + 1])[0][len("lib") :]
    del sys.argv[python_lib_idx : python_lib_idx + 2]

    # Library search paths from CMakeLists (passed via LIBRARY_DIRS env var)
    lib_search_paths = os.environ.get("LIBRARY_DIRS", "").split(":")
    lib_search_paths = [p for p in lib_search_paths if p]  # Filter empty strings

    # All C++ dependencies consolidated into libthrift_python_cpp.so, which
    # records the shared libraries it needs. Extensions link only it and the
    # shared libraries that their own code calls into.
    dynamic_libs = [
        "thrift_python_cpp",  # Contains all thrift/wangle/fizz code
        "folly",
        "fmt",
        "glog",
    ]

    extra_link_args = []

    # Read LDFLAGS from environment
    ldflags_str = os.environ.get("LDFLAGS", "")
    if ldflags_str:
        import shlex

        extra_link_args.extend(shlex.split(ldflags_str))

    # RPATH for runtime library resolution
    # Use $ORIGIN so auditwheel can properly bundle libraries into the wheel.
    # $ORIGIN/.libs is where auditwheel places bundled shared libraries.
    # We also add $ORIGIN for libraries in the same directory as the extension.
    origin = "@loader_path" if sys.platform == "darwin" else "$ORIGIN"
    extra_link_args.append(f"-Wl,-rpath,{origin}/.libs")
    extra_link_args.append(f"-Wl,-rpath,{origin}")
    if sys.platform == "darwin":
        # Room for delocate, macOS's auditwheel, to rewrite the install names.
        extra_link_args.append("-Wl,-headerpad_max_install_names")

    # cythonize() copies an extension's C++ sources next to the C++ it generates
    # from the extension's .pyx, where Sink.cpp would be sink.cpp on a
    # case-insensitive file system.
    sink_cpp = "thrift/python/streaming/SinkImpl.cpp"
    if not os.path.lexists(sink_cpp):
        os.symlink("Sink.cpp", sink_cpp)

    common_options = {
        "language": "c++",
        "include_dirs": include_dirs,
        "library_dirs": lib_search_paths,  # Tell linker where to find dynamic libraries
        # On macOS, the interpreter that loads an extension provides Python's
        # symbols, and a linked libpython would be a second, uninitialized one.
        "libraries": dynamic_libs + ([] if sys.platform == "darwin" else [python_lib]),
        "extra_compile_args": ["-std=c++20", "-fcoroutines"],
        "extra_link_args": extra_link_args,
    }

    exts = [
        # thrift.python extension modules
        Extension(
            "thrift.python.adapter",
            sources=["thrift/python/adapter.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.async_client_factory",
            sources=["thrift/python/client/async_client_factory.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.async_client",
            sources=["thrift/python/client/async_client.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.omni_client",
            sources=["thrift/python/client/omni_client.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.py_bridge.py_bridge_channel",
            sources=[
                "thrift/python/client/py_bridge/py_bridge_channel.pyx",
                "thrift/python/client/py_bridge/PyBridgeRequestChannel.cpp",
                "thrift/python/client/py_bridge/PySender.cpp",
            ],
            **common_options,
        ),
        Extension(
            "thrift.python.client.request_channel",
            sources=["thrift/python/client/request_channel.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.ssl",
            sources=["thrift/python/client/ssl.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.sync_channel_factory",
            sources=["thrift/python/client/sync_channel_factory.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.sync_client_factory",
            sources=["thrift/python/client/sync_client_factory.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.client.sync_client",
            sources=["thrift/python/client/sync_client.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.common",
            sources=["thrift/python/common.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.converter",
            sources=["thrift/python/converter.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.exceptions",
            sources=["thrift/python/exceptions.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.mutable_containers",
            sources=["thrift/python/mutable_containers.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.mutable_exceptions",
            sources=["thrift/python/mutable_exceptions.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.mutable_serializer",
            sources=["thrift/python/mutable_serializer.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.mutable_typeinfos",
            sources=["thrift/python/mutable_typeinfos.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.mutable_types",
            sources=["thrift/python/mutable_types.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.protocol",
            sources=["thrift/python/protocol.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.reflection_enums",
            sources=["thrift/python/reflection_enums.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.serializer",
            sources=["thrift/python/serializer.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.server",
            sources=[
                "thrift/python/server.pyx",
                "thrift/python/server/PythonAsyncProcessor.cpp",
                "thrift/python/server/PythonAsyncProcessorFactory.cpp",
                "thrift/python/server/PythonServiceSchema.cpp",
                "thrift/python/server/event_handler.cpp",
                "thrift/python/server/interceptor/PythonServiceInterceptor.cpp",
                "thrift/python/std_libcpp.cpp",
            ],
            define_macros=[("__PYX_ENUM_CLASS_DECL", "")],
            **common_options,
        ),
        # thrift.python.streaming extension modules
        # Each .pyx file generates to generated/*.cpp (via build_dir="generated")
        # Handwritten .cpp files (e.g., Sink.cpp, bidi_stream.cpp) are also compiled
        Extension(
            "thrift.python.streaming.stream",
            sources=["thrift/python/streaming/stream.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.streaming.py_promise",
            sources=["thrift/python/streaming/py_promise.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.streaming.python_user_exception",
            sources=[
                "thrift/python/streaming/python_user_exception.pyx",
                "thrift/python/streaming/PythonUserException.cpp",
            ],
            **common_options,
        ),
        Extension(
            "thrift.python.streaming.sink",
            sources=[
                "thrift/python/streaming/sink.pyx",
                sink_cpp,
            ],
            **common_options,
        ),
        Extension(
            "thrift.python.streaming.bidistream",
            sources=[
                "thrift/python/streaming/bidistream.pyx",
                "thrift/python/streaming/bidi_stream.cpp",
            ],
            **common_options,
        ),
        Extension(
            "thrift.python.streaming.closeable",
            sources=["thrift/python/streaming/closeable.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.types",
            sources=["thrift/python/_types.pyx"],
            **common_options,
        ),
        # Additional thrift.python extension modules
        Extension(
            "thrift.python.any.serializer",
            sources=["thrift/python/any/serializer.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.conformance.universal_name",
            sources=["thrift/python/conformance/universal_name.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.mutable_converter",
            sources=["thrift/python/mutable_converter.pyx"],
            **common_options,
        ),
        # NOTE: thrift.python.server.* submodule extensions are NOT built here.
        # They would conflict with the thrift.python.server extension module (.so).
        # All imports use thrift.python.server_impl.* instead (see server.pyx, py3/server.pyx).
        # thrift.python.server_impl extension modules
        Extension(
            "thrift.python.server_impl.async_processor",
            sources=["thrift/python/server_impl/async_processor.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.server_impl.python_async_processor",
            sources=["thrift/python/server_impl/python_async_processor.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.server_impl.request_context",
            sources=[
                "thrift/python/server_impl/request_context.pyx",
                "thrift/python/server/request_context_holder.cpp",
            ],
            **common_options,
        ),
        Extension(
            "thrift.python.server_impl.interceptor.server_module",
            sources=["thrift/python/server_impl/interceptor/server_module.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.python.server_impl.interceptor.service_interceptor",
            sources=["thrift/python/server_impl/interceptor/service_interceptor.pyx"],
            **common_options,
        ),
        # thrift.py3 extension modules
        Extension(
            "thrift.py3.exceptions",
            sources=["thrift/py3/exceptions.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.serializer",
            sources=["thrift/py3/serializer.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.server",
            sources=[
                "thrift/py3/server.pyx",
                "thrift/python/server/event_handler.cpp",
            ],
            **common_options,
        ),
        Extension(
            "thrift.py3.stream",
            sources=["thrift/py3/_stream.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.types",
            sources=["thrift/py3/types.pyx"],
            **common_options,
        ),
        # Additional thrift.py3 extension modules
        Extension(
            "thrift.py3.builder",
            sources=["thrift/py3/builder.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.client",
            sources=["thrift/py3/client.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.converter",
            sources=["thrift/py3/converter.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.metadata",
            sources=["thrift/py3/metadata.pyx"],
            **common_options,
        ),
        Extension(
            "thrift.py3.reflection",
            sources=["thrift/py3/reflection.pyx"],
            **common_options,
        ),
    ]

    # CMake passes THRIFT_BUILD_TESTS=1 when THRIFT_TESTS is on.
    build_tests_flag = os.environ.get("THRIFT_BUILD_TESTS", "0")
    if build_tests_flag not in ("0", "1"):
        sys.exit(f"THRIFT_BUILD_TESTS must be 0 or 1, not {build_tests_flag!r}")
    build_tests = build_tests_flag == "1"

    if build_tests:
        test_extensions = [
            Extension(
                "thrift.python.test.request_context_extractor.request_context_extractor",
                sources=[
                    "thrift/python/test/request_context_extractor/request_context_extractor.pyx"
                ],
                **common_options,
            ),
            Extension(
                "thrift.python.test.python_async_processor_factory_test",
                sources=["thrift/python/test/python_async_processor_factory_test.pyx"],
                **common_options,
            ),
            Extension(
                "thrift.python.test.typeinfo_test",
                sources=["thrift/python/test/typeinfo_test.pyx"],
                **common_options,
            ),
            # client/test Cython helpers (thrift.python.* namespace for internal use)
            Extension(
                "thrift.python.client.test.event_handler_helper",
                sources=["thrift/python/client/test/event_handler_helper.pyx"],
                **common_options,
            ),
            Extension(
                "thrift.python.client.test.exceptions_helper",
                sources=["thrift/python/client/test/exceptions_helper.pyx"],
                **common_options,
            ),
            # client/test Cython helpers (thrift.lib.python.* namespace for test imports)
            Extension(
                "thrift.lib.python.client.test.event_handler_helper",
                sources=["thrift/lib/python/client/test/event_handler_helper.pyx"],
                **common_options,
            ),
            Extension(
                "thrift.lib.python.client.test.compression_test_helper",
                sources=["thrift/lib/python/client/test/compression_test_helper.pyx"],
                **common_options,
            ),
            Extension(
                "thrift.lib.python.client.test.exceptions_helper",
                sources=["thrift/lib/python/client/test/exceptions_helper.pyx"],
                **common_options,
            ),
            Extension(
                "thrift.lib.python.client.test.client_event_handler.helper",
                sources=[
                    "thrift/lib/python/client/test/client_event_handler/helper.pyx"
                ],
                **common_options,
            ),
            # event_handlers/helper extension for client_server tests
            Extension(
                "thrift.lib.python.test.event_handlers.helper",
                sources=["thrift/lib/python/test/event_handlers/helper.pyx"],
                **common_options,
            ),
            # metadata_response extension for metadata response tests
            # Uses header-only C++ implementation in metadata_response.h
            Extension(
                "thrift.lib.python.test.metadata_response.metadata_response",
                sources=[
                    "thrift/lib/python/test/metadata_response/metadata_response.pyx"
                ],
                **common_options,
            ),
        ]

        # Filter to extensions whose source files exist
        available = [ext for ext in test_extensions if os.path.exists(ext.sources[0])]
        missing_names = {ext.name for ext in test_extensions if ext not in available}

        if missing_names:
            print(
                f"WARNING: THRIFT_BUILD_TESTS=1 but {len(missing_names)} test extension(s) missing source files:"
            )
            for name in sorted(missing_names):
                print(f"  - {name}")

        print(f"Building {len(available)} test extension(s)")
        exts.extend(available)
    else:
        print("Skipping test extensions (THRIFT_BUILD_TESTS=0)")

    # Base packages always included
    packages = [
        "thrift",
        "thrift.python",
        "thrift.python.any",
        "thrift.python.reflection",
        "thrift.python.client",
        "thrift.python.client.py_bridge",
        "thrift.python.conformance",
        "thrift.python.schema",
        "thrift.python.server_impl",
        "thrift.python.server_impl.execution",
        "thrift.python.server_impl.interceptor",
        "thrift.python.streaming",
        "thrift.py3",
        "thrift.lib",
        "thrift.lib.python",
        "apache.thrift.metadata",
        # Folly Python bindings bundled into thrift wheel
        # (folly doesn't build a wheel yet)
        "folly",
    ]

    # Test-only package (directory created by test symlinks)
    if build_tests:
        packages.extend(["thrift.lib.python.client", "thrift.lib.python.client.test"])

    setup(
        name="thrift",
        version="0.0.1",
        packages=packages,
        package_data={"": ["*.pxd", "*.h", "*.so"]},
        # bdist_wheel packages everything under build/lib, so a tests-off
        # build must not reuse the one a tests-on build filled.
        options={"build": {"build_base": "build" if build_tests else "build-notests"}},
        setup_requires=["cython"],
        zip_safe=False,
        ext_modules=cythonize(
            exts,
            compiler_directives={"language_level": 3},
            build_dir="generated",
            include_path=include_dirs,  # Allow Cython to find folly .pxd files
        ),
    )
