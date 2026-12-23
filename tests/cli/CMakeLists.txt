add_executable(cli_tests test_cli.cpp)
target_link_libraries(cli_tests PRIVATE replicafabric)
rf_configure_target(cli_tests)
add_test(NAME cli_tests COMMAND cli_tests "$<TARGET_FILE:replicafabric-cli>")
