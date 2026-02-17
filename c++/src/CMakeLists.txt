 # Find ZMQ package
#find_package(ZeroMQ  REQUIRED)

find_package(PkgConfig REQUIRED)
find_package(Threads REQUIRED)
pkg_check_modules(ZeroMQ REQUIRED libzmq)

include_directories(${ZeroMQ_INCLUDE_DIRS} 
                    ${CMAKE_SOURCE_DIR}/../../concurrentqueue)
message(STATUS "Moody  include dirs: ${CMAKE_SOURCE_DIR}/../../concurrentqueue")                    
link_directories(${ZeroMQ_LIBRARY_DIRS})

# Add debug symbol flags for Debug builds
set(CMAKE_C_FLAGS_DEBUG "${CMAKE_C_FLAGS_DEBUG} -g")
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -g")

# Set output directory for binaries
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_SOURCE_DIR}/bin)

# Add executable
add_executable(zmq_bm main.cpp)

# Link ZMQ library
target_link_libraries(zmq_bm PRIVATE zmq)
target_link_libraries(zmq_bm PRIVATE Threads::Threads)

# Include ZMQ headers
#target_include_directories(zmq_bm PRIVATE ${ZMQ_INCLUDE_DIRS})
target_link_libraries(zmq_bm PRIVATE ${ZeroMQ_LIBRARIES}) 