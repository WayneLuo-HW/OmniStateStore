file(GLOB_RECURSE BSS_EXECUTOR *.cpp *.h)
add_library(bss_executor STATIC ${BSS_EXECUTOR})

find_package(Threads REQUIRED)
target_link_libraries(bss_executor PRIVATE Threads::Threads)