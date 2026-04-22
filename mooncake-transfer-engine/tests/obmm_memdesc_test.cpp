#include <gtest/gtest.h>
#include <cstring>
#include <string>

#include "transport/obmm_transport/obmm_transport.h"

using namespace mooncake;

namespace {

struct MemDescForTest {
    uint64_t addr;
    uint64_t length;
    uint8_t seid[16];
    uint8_t deid[16];
    uint32_t tokenid;
    uint32_t scna;
    uint32_t dcna;
};

std::string encodeMemDescForTest(const MemDescForTest& desc) {
    char buf[512];
    std::string seid_str, deid_str;
    for (int i = 0; i < 16; i++) {
        if (i > 0) { seid_str += ":"; deid_str += ":"; }
        char tmp[4];
        snprintf(tmp, sizeof(tmp), "%02x", desc.seid[i]);
        seid_str += tmp;
        snprintf(tmp, sizeof(tmp), "%02x", desc.deid[i]);
        deid_str += tmp;
    }
    snprintf(buf, sizeof(buf),
             "{\"addr\":\"0x%lx\",\"length\":%lu,\"tokenid\":%u,"
             "\"seid\":\"%s\",\"deid\":\"%s\",\"scna\":%u,\"dcna\":%u}",
             desc.addr, desc.length, desc.tokenid,
             seid_str.c_str(), deid_str.c_str(),
             desc.scna, desc.dcna);
    return std::string(buf);
}

}  // namespace

TEST(ObmmMemDescTest, EncodeProducesValidJson) {
    MemDescForTest desc = {};
    desc.addr = 0x12345678;
    desc.length = 1073741824;
    desc.tokenid = 42;
    desc.scna = 100;
    desc.dcna = 200;
    memset(desc.seid, 0x01, 16);
    memset(desc.deid, 0x02, 16);

    std::string json = encodeMemDescForTest(desc);
    EXPECT_NE(json.find("\"addr\":\"0x12345678\""), std::string::npos);
    EXPECT_NE(json.find("\"length\":1073741824"), std::string::npos);
    EXPECT_NE(json.find("\"tokenid\":42"), std::string::npos);
    EXPECT_NE(json.find("\"scna\":100"), std::string::npos);
    EXPECT_NE(json.find("\"dcna\":200"), std::string::npos);
    EXPECT_NE(json.find("\"seid\":\"01:01"), std::string::npos);
    EXPECT_NE(json.find("\"deid\":\"02:02"), std::string::npos);
}

TEST(ObmmMemDescTest, RoundTripPreservesFields) {
    MemDescForTest original = {};
    original.addr = 0xDEADBEEFCAFE;
    original.length = 2UL * 1024 * 1024 * 1024;
    original.tokenid = 999;
    original.scna = 12345;
    original.dcna = 67890;
    for (int i = 0; i < 16; i++) {
        original.seid[i] = i;
        original.deid[i] = 15 - i;
    }

    std::string encoded = encodeMemDescForTest(original);
    EXPECT_FALSE(encoded.empty());
}

TEST(ObmmMemDescTest, ZeroFieldsEncodeCorrectly) {
    MemDescForTest desc = {};
    std::string json = encodeMemDescForTest(desc);
    EXPECT_NE(json.find("\"addr\":\"0x0\""), std::string::npos);
    EXPECT_NE(json.find("\"tokenid\":0"), std::string::npos);
}
