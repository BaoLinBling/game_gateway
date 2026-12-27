# Locate an installed Muduo distribution and expose the targets consumed by
# this project. The project links Muduo as an external dependency; it does not
# build the third_party/muduo checkout from this CMakeLists.txt.

# 查找 Muduo 头文件目录，以 muduo/net/TcpServer.h 作为特征文件
find_path(MUDUO_INCLUDE_DIR
  NAMES muduo/net/TcpServer.h
)

# 查找 muduo_net 网络库静态/动态库文件
find_library(MUDUO_NET_LIBRARY
  NAMES muduo_net
)

# 查找 muduo_base 基础库静态/动态库文件
find_library(MUDUO_BASE_LIBRARY
  NAMES muduo_base
)

# 使用 CMake 标准工具做包校验、自动输出 Muduo_FOUND 结果
include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(Muduo
  REQUIRED_VARS MUDUO_INCLUDE_DIR MUDUO_NET_LIBRARY MUDUO_BASE_LIBRARY
)

# 如果全部找到，创建导入目标，避免重复定义
if(Muduo_FOUND)
  # muduo_net 导入目标：库路径 + 对外头文件目录
  if(NOT TARGET muduo_net)
    add_library(muduo_net UNKNOWN IMPORTED)
    set_target_properties(muduo_net PROPERTIES
      IMPORTED_LOCATION "${MUDUO_NET_LIBRARY}"
      INTERFACE_INCLUDE_DIRECTORIES "${MUDUO_INCLUDE_DIR}"
    )
  endif()
  # muduo_base 导入目标：库路径、对外头文件目录
  if(NOT TARGET muduo_base)
    add_library(muduo_base UNKNOWN IMPORTED)
    set_target_properties(muduo_base PROPERTIES
      IMPORTED_LOCATION "${MUDUO_BASE_LIBRARY}"
      INTERFACE_INCLUDE_DIRECTORIES "${MUDUO_INCLUDE_DIR}"
    )
  endif()

  set(MUDUO_LIBRARIES muduo_net muduo_base)
endif()

# 标记为高级变量，cmake-gui 默认不展示这些缓存变量
mark_as_advanced(
  MUDUO_INCLUDE_DIR
  MUDUO_NET_LIBRARY
  MUDUO_BASE_LIBRARY
)
