cmake_minimum_required(VERSION 3.28)
project(velox4jcpp)

# Allow bundled dependencies (e.g., glog) that still use cmake_policy(VERSION)
# calls requiring compatibility with CMake < 3.5, which was removed in CMake 4.
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

include(FetchContent)

# Preconditions.
if(NOT UNIX)
  message(
    FATAL_ERROR
      "The project velox4j-cpp only supports UNIX-based systems at the moment.")
endif()

# Compile options.
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED TRUE)
set(CMAKE_CXX_EXTENSIONS ON)
set(CMAKE_POSITION_INDEPENDENT_CODE TRUE)

# Velox4J option definitions.
option(VELOX4J_ENABLE_CCACHE "Use ccache if installed." ON)
option(VELOX4J_BUILD_TESTING "Build Velox4J tests." ON)

# Velox4J non-bool option definitions.
set(VELOX4J_INSTALL_DESTINATION
    "lib"
    CACHE
      STRING
      "The directory Velox4J's libraries are installed. This is relative to the value of CMAKE_INSTALL_PREFIX."
)

# Setup JNI.
find_package(Java REQUIRED)
find_package(JNI REQUIRED)
if(JNI_FOUND)
  message(STATUS "JNI_INCLUDE_DIRS=${JNI_INCLUDE_DIRS}")
  message(STATUS "JNI_LIBRARIES=${JNI_LIBRARIES}")
endif()
include(UseJava)

# Check for SO_INCOMING_NAPI_ID availability and define it if missing. This is
# needed for CentOS 7 and other systems with older kernel headers.
include(CheckSymbolExists)
check_symbol_exists(SO_INCOMING_NAPI_ID "sys/socket.h;linux/socket.h"
                    HAVE_SO_INCOMING_NAPI_ID)
if(NOT HAVE_SO_INCOMING_NAPI_ID)
  message(
    STATUS
      "SO_INCOMING_NAPI_ID not found, defining it for compatibility with older kernels"
  )
  add_compile_definitions(SO_INCOMING_NAPI_ID=56)
endif()

# Set Velox options.
set(VELOX_DEPENDENCY_SOURCE AUTO)
set(VELOX_ENABLE_CCACHE ON)
set(VELOX_MONO_LIBRARY ON)
set(VELOX_BUILD_SHARED ON)
set(VELOX_BUILD_STATIC OFF)
set(VELOX_ENABLE_ARROW ON)
set(VELOX_BUILD_TESTING OFF)
if(VELOX4J_BUILD_TESTING)
  set(VELOX_BUILD_TEST_UTILS ON)
endif()
if(NOT VELOX4J_ENABLE_CCACHE)
  set(VELOX_ENABLE_CCACHE OFF)
endif()

# Import Velox.
set(VELOX_PATCH_DIR ${CMAKE_CURRENT_LIST_DIR}/cmake/patches/velox)
set(VELOX_REF_FILE ${CMAKE_CURRENT_LIST_DIR}/velox-ref.txt)
set(VELOX_REF_MD5_FILE ${CMAKE_CURRENT_LIST_DIR}/velox-ref-md5.txt)
set(VELOX_REPO facebookincubator/velox)
file(STRINGS ${VELOX_REF_FILE} VELOX_REF)
file(STRINGS ${VELOX_REF_MD5_FILE} VELOX_SOURCE_URL_MD5)
set(VELOX_SOURCE_URL
    "https://github.com/${VELOX_REPO}/archive/${VELOX_REF}.zip")
FetchContent_Declare(
  velox
  URL ${VELOX_SOURCE_URL}
  URL_HASH MD5=${VELOX_SOURCE_URL_MD5}
  PATCH_COMMAND
    ${CMAKE_COMMAND} -DSOURCE_DIR=<SOURCE_DIR> -DPATCH_DIR=${VELOX_PATCH_DIR}
    -P ${VELOX_PATCH_DIR}/apply.cmake)
# Nothing outside libvelox.so replaces Velox's functions, so Velox calls them
# directly rather than through the PLT, and GCC may inline them.
string(APPEND CMAKE_CXX_FLAGS " -fno-semantic-interposition")
FetchContent_MakeAvailable(velox)
target_link_options(velox PRIVATE -Wl,-Bsymbolic-functions)

# Workaround for CI: GCC needs about 7 GB for each of these files, so compiling
# them at once runs out of memory on a 16 GB runner. These options make GCC free
# memory more often.
set(VELOX_PRESTO_DIR ${velox_SOURCE_DIR}/velox/functions/prestosql)
set(VELOX_HEAVY_SOURCES
    ${VELOX_PRESTO_DIR}/aggregates/MaxByAggregate.cpp
    ${VELOX_PRESTO_DIR}/aggregates/MinByAggregate.cpp
    ${VELOX_PRESTO_DIR}/registration/ArrayFunctionsRegistration.cpp)
foreach(source ${VELOX_HEAVY_SOURCES})
  # CMake ignores options set on a missing file, so a rename in Velox would
  # silently drop them.
  if(NOT EXISTS ${source})
    message(FATAL_ERROR "${source} doesn't exist. Was it renamed in Velox?")
  endif()
endforeach()
set_source_files_properties(
  ${VELOX_HEAVY_SOURCES} TARGET_DIRECTORY velox
  PROPERTIES COMPILE_OPTIONS
             "--param=ggc-min-expand=10;--param=ggc-min-heapsize=32768")

# Import JniHelpers.
set(JNI_HELPERS_REPO spotify/JniHelpers)
set(JNI_HELPERS_REF 956649eb352252ff6c43362d9b9c526f9241e480)
FetchContent_Declare(
  JniHelpers
  GIT_REPOSITORY https://github.com/${JNI_HELPERS_REPO}.git
  GIT_TAG ${JNI_HELPERS_REF} # release-1.10.0
)
FetchContent_MakeAvailable(JniHelpers)
set_property(TARGET JniHelpers PROPERTY CXX_STANDARD 17)
set_property(TARGET JniHelpersTest PROPERTY CXX_STANDARD 17)

# Import knobconf. A snapshot package is replaced on each publish, so it has no
# URL_HASH; a released version should pin one.
set(KNOBCONF_REPO boostscale/knobconf)
set(KNOBCONF_VERSION 0.1.0-SNAPSHOT)
FetchContent_Declare(
  knobconf
  URL https://github.com/${KNOBCONF_REPO}/releases/download/v${KNOBCONF_VERSION}/knobconf-cmake.tar.gz
)
FetchContent_MakeAvailable(knobconf)

# Directories of Velox4J.
set(VELOX4J_SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}/main)
set(VELOX4J_TEST_DIR ${CMAKE_CURRENT_LIST_DIR}/test)

# Setup compiler launcher to ccache if using similar code with Velox.
if(VELOX4J_ENABLE_CCACHE
   AND NOT CMAKE_C_COMPILER_LAUNCHER
   AND NOT CMAKE_CXX_COMPILER_LAUNCHER)
  find_program(CCACHE_FOUND ccache)
  if(CCACHE_FOUND)
    message(STATUS "Using ccache: ${CCACHE_FOUND}")
    set(CMAKE_C_COMPILER_LAUNCHER ${CCACHE_FOUND})
    set(CMAKE_CXX_COMPILER_LAUNCHER ${CCACHE_FOUND})
    # keep comments as they might matter to the compiler
    set(ENV{CCACHE_COMMENTS} "1")
  endif()
endif()

# Setup compiler flags using Velox's provided script.
execute_process(
  COMMAND
    bash -c
    "( source ${velox_SOURCE_DIR}/scripts/setup-helper-functions.sh && echo -n $(get_cxx_flags $ENV{CPU_TARGET}))"
  OUTPUT_VARIABLE SCRIPT_CXX_FLAGS
  RESULT_VARIABLE COMMAND_STATUS)
if(COMMAND_STATUS EQUAL "1")
  message(FATAL_ERROR "Unable to determine compiler flags!")
endif()
message("Setting CMAKE_CXX_FLAGS=${SCRIPT_CXX_FLAGS}")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${SCRIPT_CXX_FLAGS}")

# Continue to build.
add_subdirectory(main)
if(VELOX4J_BUILD_TESTING)
  add_subdirectory(test)
endif()
