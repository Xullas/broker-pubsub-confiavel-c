cmake_minimum_required(VERSION 3.16)
project(trabalhoFinalSD C)

set(CMAKE_C_STANDARD 11)
find_package(Threads REQUIRED)

add_executable(broker broker.c)
add_executable(producer producer.c)
add_executable(consumer consumer.c)

target_link_libraries(broker PRIVATE Threads::Threads)
target_link_libraries(producer PRIVATE Threads::Threads)
target_link_libraries(consumer PRIVATE Threads::Threads)

if(WIN32)
    target_link_libraries(broker PRIVATE ws2_32)
    target_link_libraries(producer PRIVATE ws2_32)
    target_link_libraries(consumer PRIVATE ws2_32)
endif()