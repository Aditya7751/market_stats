add_executable(mdt_tests
    test_main.cpp
    test_welford.cpp
    test_rolling_window.cpp
    test_symbol_stats.cpp
    test_adapters.cpp
    test_pipeline.cpp
)

target_link_libraries(mdt_tests PRIVATE mdt_core vendor_catch2)

if(NOT MSVC)
    target_compile_options(mdt_tests PRIVATE -Wall -Wextra)
endif()

add_test(NAME mdt_tests COMMAND mdt_tests)
