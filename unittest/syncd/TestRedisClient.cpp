#include "RedisClient.h"
#include "sairediscommon.h"
#include "sai_serialize.h"

#include "swss/redisapi.h"
#include "swss/redispipeline.h"
#include "swss/redisreply.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdio>
#include <functional>
#include <stdexcept>

using namespace syncd;

namespace
{
const sai_object_id_t SWITCH_VID = 0x21000000000000;
const sai_object_id_t BV_VID = 0x26000000000001;
const sai_object_id_t PORT_VID = 0x3a000000000001;
const std::string FDB_PATTERN = ASIC_STATE_TABLE ":SAI_OBJECT_TYPE_FDB_ENTRY:*";

std::string fdbKey(uint32_t index, sai_object_id_t bvId)
{
    char mac[18];
    std::snprintf(mac, sizeof(mac), "02:11:22:%02x:%02x:%02x",
            (index >> 16) & 0xff, (index >> 8) & 0xff, index & 0xff);

    return ASIC_STATE_TABLE ":SAI_OBJECT_TYPE_FDB_ENTRY:{\"bvid\":\"" +
        sai_serialize_object_id(bvId) + "\",\"mac\":\"" + mac +
        "\",\"switch_id\":\"" + sai_serialize_object_id(SWITCH_VID) + "\"}";
}

class ObservedRedisClient : public RedisClient
{
public:
    ObservedRedisClient(
            std::shared_ptr<swss::DBConnector> db,
            std::function<void()> afterBatch):
        RedisClient(db),
        m_afterBatch(std::move(afterBatch))
    {
    }

protected:
    size_t flushFdbBatch(const std::vector<std::string>& keys,
            const std::string& port, int flushStatic) override
    {
        auto removed = RedisClient::flushFdbBatch(keys, port, flushStatic);
        m_afterBatch();
        return removed;
    }

private:
    std::function<void()> m_afterBatch;
};
}

class RedisClientFdbFlush : public ::testing::Test
{
protected:
    std::shared_ptr<swss::DBConnector> db;
    std::unique_ptr<RedisClient> client;
    std::string savedSlowlogThreshold;
    std::string savedSlowlogLength;

    void SetUp() override
    {
        db = std::make_shared<swss::DBConnector>("ASIC_DB", 0, true);
        ASSERT_TRUE(db->flushdb());
        client = std::make_unique<RedisClient>(db);
    }

    void TearDown() override
    {
        if (!savedSlowlogThreshold.empty())
        {
            setConfig("slowlog-log-slower-than", savedSlowlogThreshold);
            setConfig("slowlog-max-len", savedSlowlogLength);
        }

        if (db)
        {
            EXPECT_TRUE(db->flushdb());
        }
    }

    std::string getConfig(const std::string& name)
    {
        swss::RedisCommand command;
        command.format("CONFIG GET %s", name.c_str());
        swss::RedisReply reply(db.get(), command, REDIS_REPLY_ARRAY);
        if (reply.getChildCount() != 2)
        {
            throw std::runtime_error("Missing Redis configuration: " + name);
        }
        swss::RedisReply value(reply.releaseChild(1));
        return value.getReply<std::string>();
    }

    void setConfig(const std::string& name, const std::string& value)
    {
        swss::RedisCommand command;
        command.format("CONFIG SET %s %s", name.c_str(), value.c_str());
        swss::RedisReply reply(db.get(), command, REDIS_REPLY_STATUS);
        reply.checkStatusOK();
    }

    void seed(uint32_t count, bool mixed)
    {
        swss::RedisPipeline pipeline(db.get());
        for (uint32_t i = 0; i < count; ++i)
        {
            auto bvId = mixed && i % 2 ? BV_VID + 1 : BV_VID;
            auto portId = mixed && i % 3 ? PORT_VID + 1 : PORT_VID;
            auto type = mixed && i % 5 == 0 ?
                "SAI_FDB_ENTRY_TYPE_STATIC" : "SAI_FDB_ENTRY_TYPE_DYNAMIC";
            swss::RedisCommand command;
            command.format("HSET %s SAI_FDB_ENTRY_ATTR_TYPE %s SAI_FDB_ENTRY_ATTR_BRIDGE_PORT_ID %s",
                    fdbKey(i, bvId).c_str(), type, sai_serialize_object_id(portId).c_str());
            pipeline.push(command, REDIS_REPLY_INTEGER);
        }
        pipeline.flush();
        db->hset("FDB_FLUSH_TEST_METADATA", "value", "preserved");
    }

    std::vector<std::string> keys()
    {
        auto result = db->keys(FDB_PATTERN);
        std::sort(result.begin(), result.end());
        return result;
    }
};

TEST_F(RedisClientFdbFlush, matchesLegacyFilters)
{
    auto legacySha = swss::loadRedisScript(db.get(), swss::loadLuaScript("fdb_flush.lua"));
    const std::vector<sai_object_id_t> ports = {SAI_NULL_OBJECT_ID, PORT_VID};
    const std::vector<sai_object_id_t> bridges = {SAI_NULL_OBJECT_ID, BV_VID};
    const std::vector<std::pair<sai_fdb_flush_entry_type_t, std::vector<int>>> types = {
        {SAI_FDB_FLUSH_ENTRY_TYPE_DYNAMIC, {0}},
        {SAI_FDB_FLUSH_ENTRY_TYPE_STATIC, {1}},
        {SAI_FDB_FLUSH_ENTRY_TYPE_ALL, {0, 1}},
    };

    for (auto port : ports)
    {
        for (auto bridge : bridges)
        {
            for (const auto& type : types)
            {
                SCOPED_TRACE(std::to_string(port) + "/" +
                        std::to_string(bridge) + "/" + std::to_string(type.first));
                ASSERT_TRUE(db->flushdb());
                seed(1024, true);

                std::string pattern = bridge == SAI_NULL_OBJECT_ID ? FDB_PATTERN :
                    FDB_PATTERN + sai_serialize_object_id(bridge) + "*";
                std::string portString = port == SAI_NULL_OBJECT_ID ? "" :
                    sai_serialize_object_id(port);
                for (int flag : type.second)
                {
                    swss::RedisCommand command;
                    command.format("EVALSHA %s 3 %s %s %s", legacySha.c_str(),
                            pattern.c_str(), portString.c_str(), std::to_string(flag).c_str());
                    swss::RedisReply reply(db.get(), command);
                }
                auto expected = keys();

                ASSERT_TRUE(db->flushdb());
                seed(1024, true);
                client->processFlushEvent(SWITCH_VID, port, bridge, type.first);
                EXPECT_EQ(keys(), expected);
                auto value = db->hget("FDB_FLUSH_TEST_METADATA", "value");
                ASSERT_NE(value, nullptr);
                EXPECT_EQ(*value, "preserved");
            }
        }
    }
}

TEST_F(RedisClientFdbFlush, handlesEmptyTableAndRejectsInvalidType)
{
    EXPECT_NO_THROW(client->processFlushEvent(SWITCH_VID, SAI_NULL_OBJECT_ID,
                SAI_NULL_OBJECT_ID, SAI_FDB_FLUSH_ENTRY_TYPE_DYNAMIC));

    seed(32, true);
    auto before = keys();
    EXPECT_THROW(client->processFlushEvent(SWITCH_VID, SAI_NULL_OBJECT_ID,
                SAI_NULL_OBJECT_ID, static_cast<sai_fdb_flush_entry_type_t>(-1)),
            std::runtime_error);
    EXPECT_THROW(client->flushFdbBatch({}, "", 0), std::runtime_error);
    EXPECT_THROW(client->flushFdbBatch(std::vector<std::string>(257, fdbKey(0, BV_VID)),
                "", 0), std::runtime_error);
    EXPECT_EQ(keys(), before);
}

TEST_F(RedisClientFdbFlush, boundsEveryLuaInvocation)
{
    seed(4096, false);
    savedSlowlogLength = getConfig("slowlog-max-len");
    savedSlowlogThreshold = getConfig("slowlog-log-slower-than");
    setConfig("slowlog-max-len", "16384");
    setConfig("slowlog-log-slower-than", "0");
    swss::RedisReply reset(db.get(), "SLOWLOG RESET", REDIS_REPLY_STATUS);
    reset.checkStatusOK();

    client->processFlushEvent(SWITCH_VID, SAI_NULL_OBJECT_ID,
            SAI_NULL_OBJECT_ID, SAI_FDB_FLUSH_ENTRY_TYPE_DYNAMIC);
    EXPECT_TRUE(keys().empty());

    swss::RedisReply log(db.get(), "SLOWLOG GET 16384", REDIS_REPLY_ARRAY);
    size_t batches = 0;
    for (size_t i = 0; i < log.getChildCount(); ++i)
    {
        swss::RedisReply entry(log.releaseChild(i));
        ASSERT_GT(entry.getChildCount(), 3u);
        swss::RedisReply args(entry.releaseChild(3));
        swss::RedisReply operation(args.releaseChild(0));
        if (operation.getReply<std::string>() != "EVALSHA")
        {
            continue;
        }
        swss::RedisReply sha(args.releaseChild(1));
        if (sha.getReply<std::string>() != client->m_fdbFlushSha)
        {
            continue;
        }
        swss::RedisReply count(args.releaseChild(2));
        auto keyCount = std::stoul(count.getReply<std::string>());
        EXPECT_GT(keyCount, 0u);
        EXPECT_LE(keyCount, 256u);
        swss::RedisReply firstKey(args.releaseChild(3));
        EXPECT_EQ(firstKey.getReply<std::string>().find('*'), std::string::npos);
        ++batches;
    }
    EXPECT_GE(batches, 16u);
}

TEST_F(RedisClientFdbFlush, servicesOtherClientsBeforeFlushCompletes)
{
    constexpr uint32_t count = 16384;
    seed(count, false);
    swss::DBConnector observer("ASIC_DB", 0, true);
    bool observedPartial = false;
    ObservedRedisClient observedClient(db, [&]
    {
        swss::RedisReply reply(&observer, "DBSIZE", REDIS_REPLY_INTEGER);
        auto remaining = reply.getReply<long long int>();
        if (remaining > 1 && remaining < count + 1)
        {
            observedPartial = true;
        }
    });

    EXPECT_NO_THROW(observedClient.processFlushEvent(SWITCH_VID, SAI_NULL_OBJECT_ID,
                SAI_NULL_OBJECT_ID, SAI_FDB_FLUSH_ENTRY_TYPE_DYNAMIC));
    EXPECT_TRUE(observedPartial);
    EXPECT_TRUE(keys().empty());
}
