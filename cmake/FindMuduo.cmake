# Locate an installed Muduo distribution and expose the targets consumed by
# this project. The project links Muduo as an external dependency; it does not
# build the third_party/muduo checkout from this CMakeLists.txt.

find_path(MUDUO_INCLUDE_DIR
  NAMES muduo/net/TcpServer.h
)

find_library(MUDUO_NET_LIBRARY
  NAMES muduo_net
)

find_library(MUDUO_BASE_LIBRARY
  NAMES muduo_base
)

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(Muduo
  REQUIRED_VARS MUDUO_INCLUDE_DIR MUDUO_NET_LIBRARY MUDUO_BASE_LIBRARY
)

if(Muduo_FOUND)
  if(NOT TARGET muduo_net)
    add_library(muduo_net UNKNOWN IMPORTED)
    set_target_properties(muduo_net PROPERTIES
      IMPORTED_LOCATION "${MUDUO_NET_LIBRARY}"
      INTERFACE_INCLUDE_DIRECTORIES "${MUDUO_INCLUDE_DIR}"
    )
  endif()

  if(NOT TARGET muduo_base)
    add_library(muduo_base UNKNOWN IMPORTED)
    set_target_properties(muduo_base PROPERTIES
      IMPORTED_LOCATION "${MUDUO_BASE_LIBRARY}"
      INTERFACE_INCLUDE_DIRECTORIES "${MUDUO_INCLUDE_DIR}"
    )
  endif()

  set(MUDUO_LIBRARIES muduo_net muduo_base)
endif()

mark_as_advanced(
  MUDUO_INCLUDE_DIR
  MUDUO_NET_LIBRARY
  MUDUO_BASE_LIBRARY
)
