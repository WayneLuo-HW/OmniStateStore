file(GLOB_RECURSE BSS_EXECUTOR *.cpp *.h)
find_package(Threads REQUIRED)
add_library(bss_executor STATIC ${BSS_EXECUTOR})
target_link_libraries(bss_executor PRIVATE Threads::Threads)