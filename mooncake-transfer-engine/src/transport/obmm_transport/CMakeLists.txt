file(GLOB OBMM_SOURCES "*.cpp")

add_library(obmm_transport OBJECT ${OBMM_SOURCES})
target_include_directories(obmm_transport PRIVATE
    ${CMAKE_SOURCE_DIR}/mooncake-transfer-engine/include
    ${CMAKE_SOURCE_DIR}/mooncake-common/include
)
target_link_libraries(obmm_transport PRIVATE JsonCpp::JsonCpp)
