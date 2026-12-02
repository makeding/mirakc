cmake_minimum_required(VERSION 3.16)
project(mirakc-tlv LANGUAGES CXX)

find_package(aribtlv 0.6.1 REQUIRED CONFIG)
add_library(mirakc-tlv STATIC main.cpp filter.cpp record.cpp)
target_compile_features(mirakc-tlv PRIVATE cxx_std_20)
target_link_libraries(mirakc-tlv PRIVATE aribtlv::aribtlv)
install(TARGETS mirakc-tlv ARCHIVE DESTINATION lib)
install(FILES mirakc_tlv.h DESTINATION include)
