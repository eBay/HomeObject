#include "homeobj_fixture.hpp"
#include "homeobj_fixture_http.hpp"
#include <homestore/replication_service.hpp>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <future>

TEST_F(HomeObjectFixture, PGStatsTest) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    //  Create a pg, shard, put blob should succeed.
    pg_id_t pg_id{1};
    create_pg(pg_id);
    auto shard_info = create_shard(pg_id, 64 * Mi, "shard meta");
    auto shard_id = shard_info.id;
    auto s = _obj_inst->shard_manager()->get_shard(shard_id).get();
    ASSERT_TRUE(!!s);
    LOGINFO("Got shard {}", shard_info.id);
    shard_info = s.value();

    EXPECT_EQ(shard_info.id, shard_id);
    EXPECT_EQ(shard_info.placement_group, pg_id);
    EXPECT_EQ(shard_info.state, ShardInfo::State::OPEN);
    put_blob(shard_id, Blob{sisl::io_blob_safe(512u, 512u), "test_blob", 0ul});

    // seal the shard
    shard_info = seal_shard(shard_id);
    EXPECT_EQ(shard_info.id, shard_id);
    EXPECT_EQ(shard_info.placement_group, pg_id);
    EXPECT_EQ(shard_info.state, ShardInfo::State::SEALED);
    LOGINFO("Sealed shard {}", shard_id);

    // create a 2nd shard
    auto shard_info2 = create_shard(pg_id, 64 * Mi, "shard meta");
    auto shard_id2 = shard_info2.id;
    auto s2 = _obj_inst->shard_manager()->get_shard(shard_id2).get();
    ASSERT_TRUE(!!s2);
    LOGINFO("Got shard {}", shard_id2);

    PGStats pg_stats;
    auto res = _obj_inst->pg_manager()->get_stats(pg_id, pg_stats);
    LOGINFO("stats={}", pg_stats.to_string());

    EXPECT_EQ(res, true);
    EXPECT_EQ(pg_stats.id, pg_id);
    EXPECT_EQ(pg_stats.total_shards, 2);
    EXPECT_EQ(pg_stats.open_shards, 1);
    // we have 3-replica test frame work now
    EXPECT_EQ(pg_stats.num_members, g_helper->members().size());

    auto stats = _obj_inst->get_stats();
    LOGINFO("HomeObj stats={}", stats.to_string());
}

TEST_F(HomeObjectFixture, PGReplicationStatus) {
    if (!SISL_OPTIONS["enable_http"].as< bool >()) { GTEST_SKIP() << "Requires --enable_http=true"; }

    const pg_id_t pg_id{1};
    create_pg(pg_id);
    const auto shard = create_shard(pg_id, 64 * Mi, "shard meta");
    if (g_helper->replica_num() != 0) return;

    ASSERT_GT(shard.create_lsn, 0);
    const auto applied = [&shard](const peer_info& peer) { return peer.last_commit_lsn >= shard.create_lsn; };
    const auto num_members = g_helper->members().size();
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    PGStats before;
    for (;;) {
        before.members.clear();
        ASSERT_TRUE(_obj_inst->pg_manager()->get_stats(pg_id, before));
        if (before.members.size() == num_members && std::all_of(before.members.begin(), before.members.end(), applied)) {
            break;
        }
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << before.to_string();
        std::this_thread::sleep_for(100ms);
    }

    // Raft progress can advance across requests. Compare each response against samples taken on either side.
    HttpHelper http("127.0.0.1", 5000 + g_helper->replica_num());
    const auto pg_response = http.get(fmt::format("/api/v1/pg?pg_id={}", pg_id));
    ASSERT_EQ(pg_response.code(), Pistache::Http::Code::Ok);
    const auto quorum_response = http.get(fmt::format("/api/v1/pg_quorum?pg_id={}", pg_id));
    ASSERT_EQ(quorum_response.code(), Pistache::Http::Code::Ok);

    PGStats after;
    ASSERT_TRUE(_obj_inst->pg_manager()->get_stats(pg_id, after));
    auto check_members = [&](const nlohmann::json& members) {
        ASSERT_EQ(members.size(), num_members);
        for (const auto& peer : before.members) {
            const auto id = boost::uuids::to_string(peer.id);
            const auto member =
                std::find_if(members.begin(), members.end(), [&](const auto& m) { return m.at("id") == id; });
            ASSERT_NE(member, members.end()) << id;
            const auto latest = std::ranges::find(after.members, peer.id, &peer_info::id);
            ASSERT_NE(latest, after.members.end()) << id;
            EXPECT_FALSE(member->contains("last_applied_lsn")) << id;
            const auto append_lsn = member->at("last_append_lsn").get< uint64_t >();
            const auto commit_lsn = member->at("last_commit_lsn").get< uint64_t >();
            EXPECT_GE(append_lsn, peer.last_append_lsn) << id;
            EXPECT_LE(append_lsn, latest->last_append_lsn) << id;
            EXPECT_GE(commit_lsn, peer.last_commit_lsn) << id;
            EXPECT_LE(commit_lsn, latest->last_commit_lsn) << id;
        }
    };
    check_members(nlohmann::json::parse(pg_response.body()).at("pg").at("members"));
    check_members(nlohmann::json::parse(quorum_response.body()).at("members"));
}

TEST_F(HomeObjectFixture, PGExceedSpaceTest) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    pg_id_t pg_id{1};
    if (0 == g_helper->replica_num()) { // leader
        auto members = g_helper->members();
        auto name = g_helper->name();
        auto info = homeobject::PGInfo(pg_id);
        info.size = 500 * Gi; // exceed local available space
        for (const auto& member : members) {
            if (0 == member.second) {
                // by default, leader is the first member
                info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second), 1});
            } else {
                info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second), 0});
            }
        }
        auto p = _obj_inst->pg_manager()->create_pg(std::move(info)).get();
        ASSERT_TRUE(p.hasError());
        PGError error = p.error();
        ASSERT_EQ(PGError::NO_SPACE_LEFT, error);
    } else {
        auto start_time = std::chrono::steady_clock::now();
        bool res = true;
        // follower need to wait for pg creation
        while (!pg_exist(pg_id)) {
            auto current_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast< std::chrono::seconds >(current_time - start_time).count();
            if (duration >= 20) {
                LOGINFO("Failed to create pg={} at follower", pg_id);
                res = false;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        }
        ASSERT_FALSE(res);
    }
}

TEST_F(HomeObjectFixture, PGSizeLessThanChunkTest) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    g_helper->sync();
    pg_id_t pg_id{1};
    if (0 == g_helper->replica_num()) { // leader
        auto members = g_helper->members();
        auto name = g_helper->name();
        auto info = homeobject::PGInfo(pg_id);
        info.size = 1; // less than chunk size
        for (const auto& member : members) {
            if (0 == member.second) {
                // by default, leader is the first member
                info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second), 1});
            } else {
                info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second), 0});
            }
        }
        auto p = _obj_inst->pg_manager()->create_pg(std::move(info)).get();
        ASSERT_TRUE(p.hasError());
        PGError error = p.error();
        ASSERT_EQ(PGError::INVALID_ARG, error);
    } else {
        auto start_time = std::chrono::steady_clock::now();
        bool res = true;
        // follower need to wait for pg creation
        while (!pg_exist(pg_id)) {
            auto current_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast< std::chrono::seconds >(current_time - start_time).count();
            if (duration >= 20) {
                LOGINFO("Failed to create pg={} at follower", pg_id);
                res = false;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        }
        ASSERT_FALSE(res);
    }
}

TEST_F(HomeObjectFixture, PGRecoveryTest) {
    auto id = _obj_inst->our_uuid();
    // test recovery with pristine state firstly
    restart();
    EXPECT_EQ(id, _obj_inst->our_uuid());

    // create 10 pg
    for (pg_id_t i = 1; i < 11; i++) {
        pg_id_t pg_id{i};
        create_pg(pg_id);
    }

    // get pg map
    std::map< pg_id_t, std::unique_ptr< PG > > pg_map;
    pg_map.swap(_obj_inst->_pg_map);

    // restart
    restart();

    // verify uuid
    EXPECT_EQ(id, _obj_inst->our_uuid());

    // verify pg map
    EXPECT_EQ(10, _obj_inst->_pg_map.size());

    for (auto const& [id, pg] : _obj_inst->_pg_map) {
        EXPECT_TRUE(pg_map.contains(id));
        auto reserved_pg = dynamic_cast< HSHomeObject::HS_PG* >(pg_map[id].get());
        auto recovered_pg = dynamic_cast< HSHomeObject::HS_PG* >(pg.get());
        EXPECT_TRUE(reserved_pg);
        EXPECT_TRUE(recovered_pg);
        verify_hs_pg(reserved_pg, recovered_pg);
    }
}

TEST_F(HomeObjectFixture, PGRecoveryWithDiskLostTest) {
    g_helper->sync();
    auto id = _obj_inst->our_uuid();
    // test recovery with pristine state firstly
    restart();
    EXPECT_EQ(id, _obj_inst->our_uuid());

    uint64_t num_pgs = 6;
    // create 10 pg
    for (pg_id_t i = 1; i <= num_pgs; i++) {
        pg_id_t pg_id{i};
        create_pg(pg_id);
    }

    // get pg map
    std::map< pg_id_t, std::unique_ptr< PG > > pg_map;
    pg_map.swap(_obj_inst->_pg_map);

    // restart with one disk lost
    LOGI("restart with one disk lost")
    restart(0, 0, 1, true);

    std::set< pg_id_t > lost_disk_pg{2, 4, 6};
    EXPECT_EQ(id, _obj_inst->our_uuid());

    // verify pg map
    EXPECT_EQ(num_pgs, _obj_inst->_pg_map.size());

    for (auto const& [id, pg] : _obj_inst->_pg_map) {
        EXPECT_TRUE(pg_map.contains(id));
        auto reserved_pg = dynamic_cast< HSHomeObject::HS_PG* >(pg_map[id].get());
        auto recovered_pg = dynamic_cast< HSHomeObject::HS_PG* >(pg.get());
        EXPECT_TRUE(reserved_pg);
        EXPECT_TRUE(recovered_pg);
        verify_hs_pg(reserved_pg, recovered_pg);
        PGStats stats;
        bool res = _obj_inst->get_stats(id, stats);
        EXPECT_TRUE(res) << "Failed to get stats pg={" << id << "}";
        if (lost_disk_pg.contains(id)) {
            // pg on lost disk should not have stats
            EXPECT_EQ(stats.id, id);
            EXPECT_NE(stats.pg_state & static_cast< uint64_t >(PGStateMask::DISK_DOWN), 0);
            LOGI("PG {} is on lost disk, stats={}", id, stats.to_string());
        } else {
            LOGI("Test get stats after disklost, pg={} stats={}", id, stats.to_string());
        }
    }

    // restart with disk back
    // TODO let uncomment this part after gc is adapted to handle new disks
    // LOGI("restart with new disks")
    // restart();
    // EXPECT_EQ(id, _obj_inst->our_uuid());
    //
    // // verify pg map
    // EXPECT_EQ(num_pgs, _obj_inst->_pg_map.size());
    //
    // for (auto const& [id, pg] : _obj_inst->_pg_map) {
    //     EXPECT_TRUE(pg_map.contains(id));
    //     auto reserved_pg = dynamic_cast< HSHomeObject::HS_PG* >(pg_map[id].get());
    //     auto recovered_pg = dynamic_cast< HSHomeObject::HS_PG* >(pg.get());
    //     EXPECT_TRUE(reserved_pg);
    //     EXPECT_TRUE(recovered_pg);
    //     verify_hs_pg(reserved_pg, recovered_pg);
    //     PGStats stats;
    //     bool res = _obj_inst->get_stats(id, stats);
    //     EXPECT_TRUE(res) << "Failed to get stats pg={" << id << "}";
    //     if (lost_disk_pg.contains(id)) {
    //         // pg on lost disk should not have stats
    //         EXPECT_EQ(stats.id, id);
    //         EXPECT_EQ(stats.pg_state & static_cast< uint64_t >(PGStateMask::DISK_DOWN), 0);
    //         LOGI("PG {} on lost disk is back, stats={}", id, stats.to_string());
    //     } else {
    //         LOGI("Test get stats after disklost, pg={} stats={}", id, stats.to_string());
    //     }
    // }
    // for (auto id : lost_disk_pg) {
    //     destroy_pg(id);
    // }
    // LOGI("verify writing data on new disk")
    // g_helper->sync();
    // std::map< pg_id_t, std::vector< shard_id_t > > pg_shard_id_vec;
    // std::map< pg_id_t, blob_id_t > pg_blob_id;
    // for (pg_id_t i = num_pgs + 1; i <= num_pgs + 4; i++) {
    //     create_pg(i);
    //     pg_blob_id[i] = 0;
    //     auto shard_info = create_shard(i, 64 * Mi);
    //     auto shard_id = shard_info.id;
    //     auto s = _obj_inst->shard_manager()->get_shard(shard_id).get();
    //     ASSERT_TRUE(!!s);
    //     pg_shard_id_vec[i].emplace_back(shard_id);
    //     LOGINFO("Created shard {} on pg={}", shard_info.id, i);
    // }
    // LOGI("going to put blobs")
    // g_helper->sync();
    // put_blobs(pg_shard_id_vec, 1, pg_blob_id);
    // verify_get_blob(pg_shard_id_vec, 1);
    //
    // LOGI("restart to verify data is still there")
    // g_helper->sync();
    // restart();
    // verify_get_blob(pg_shard_id_vec, 1);
}

TEST_F(HomeObjectFixture, ConcurrencyCreatePG) {
    g_helper->sync();

    LOGINFO("print num chunks {}", _obj_inst->chunk_selector()->m_chunks.size());
    auto const pg_num = 10;
    // concurrent create pg
    std::vector< std::future< void > > futures;
    for (pg_id_t i = 1; i <= pg_num; ++i) {
        futures.emplace_back(std::async(std::launch::async, [this, i]() { create_pg(i); }));
    }
    for (auto& future : futures) {
        future.get();
    }

    // verify all pgs are created
    for (pg_id_t i = 1; i <= pg_num; ++i) {
        ASSERT_TRUE(pg_exist(i));
        LOGINFO("Create pg={} successfully", i);
    }
}

TEST_F(HomeObjectFixture, DuplicateCreatePG) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    pg_id_t pg_id{1};
    // create pg1 with leader 0
    LOGINFO("Create pg={} with leader 0", pg_id);
    create_pg(pg_id, 0);

    // create pg1 again with leader 0, it should success because the same pg is already created
    LOGINFO("Create pg={} again with leader 0", pg_id);
    create_pg(pg_id, 0);

    auto pg_size = SISL_OPTIONS["chunks_per_pg"].as< uint64_t >() * SISL_OPTIONS["chunk_size"].as< uint64_t >() * Mi;
    uint8_t leader_replica_num = 0;
    auto members = g_helper->members();

    // create pg1 with same members, but with different size, it should failed because they are not equivalent
    if (leader_replica_num == g_helper->replica_num()) {
        LOGINFO("Create pg={} with same members but different size", pg_id);
        auto info = homeobject::PGInfo(pg_id);
        info.size = pg_size + 1 * Mi;
        for (const auto& member : members) {
            if (leader_replica_num == member.second) {
                info.members.insert(
                    homeobject::PGMember{member.first, g_helper->name() + std::to_string(member.second), 1});
            } else {
                info.members.insert(
                    homeobject::PGMember{member.first, g_helper->name() + std::to_string(member.second), 0});
            }
        }
        auto p = _obj_inst->pg_manager()->create_pg(std::move(info)).get();
        ASSERT_FALSE(p);
        ASSERT_EQ(PGError::INVALID_ARG, p.error());
    }

    // create pg1 with different members
    if (leader_replica_num == g_helper->replica_num()) {
        LOGINFO("Create pg={} with different members", pg_id);
        auto info = homeobject::PGInfo(pg_id);
        info.size = pg_size;
        for (const auto& member : members) {
            if (leader_replica_num == member.second) {
                info.members.insert(
                    homeobject::PGMember{member.first, g_helper->name() + std::to_string(member.second), 1});
            } else {
                auto uuid = boost::uuids::random_generator()();
                info.members.insert(homeobject::PGMember{uuid, g_helper->name() + std::to_string(member.second), 0});
            }
        }
        auto p = _obj_inst->pg_manager()->create_pg(std::move(info)).get();
        ASSERT_FALSE(p);
        ASSERT_EQ(PGError::INVALID_ARG, p.error());
    }

    // create pg1 with same member but with different priority
    if (leader_replica_num == g_helper->replica_num()) {
        LOGINFO("Create pg={} with same members but different leader", pg_id);
        auto info = homeobject::PGInfo(pg_id);
        info.size = pg_size;
        for (const auto& member : members) {
            // set member 1 with priority 1, others with priority 0
            if (member.second == 1) {
                info.members.insert(
                    homeobject::PGMember{member.first, g_helper->name() + std::to_string(member.second), 1});
            } else {
                info.members.insert(
                    homeobject::PGMember{member.first, g_helper->name() + std::to_string(member.second), 0});
            }
        }
        auto p = _obj_inst->pg_manager()->create_pg(std::move(info)).get();
        ASSERT_FALSE(p);
        ASSERT_EQ(PGError::INVALID_ARG, p.error());
    }
}

#ifdef _PRERELEASE
// First create is held inside _create_pg after creating_pgs_ insert.
// A duplicate during that window returns RETRY_REQUEST. After first.get() the pg is in _pg_map, so the next
// duplicate succeeds.
TEST_F(HomeObjectFixture, CreatePGRetryWhileInflight) {
    if (0 != g_helper->replica_num()) { return; }

    pg_id_t pg_id{1};
    std::promise< void > entered;
    std::promise< void > release;
    set_callback_flip("simulate_create_pg_delay", [&]() {
        entered.set_value();
        release.get_future().wait();
    });

    auto members = g_helper->members();
    auto name = g_helper->test_name();
    auto pg_size = SISL_OPTIONS["chunks_per_pg"].as< uint64_t >() * SISL_OPTIONS["chunk_size"].as< uint64_t >() * Mi;
    auto make_info = [&]() {
        auto info = homeobject::PGInfo(pg_id);
        info.size = pg_size;
        for (const auto& member : members) {
            info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second),
                                                     member.second == 0 ? 1 : 0});
        }
        return info;
    };

    auto first =
        std::async(std::launch::async, [&]() { return _obj_inst->pg_manager()->create_pg(make_info()).get(); });
    entered.get_future().wait();

    auto retry = _obj_inst->pg_manager()->create_pg(make_info()).get();
    // Release before any fatal assertion; otherwise ~future of `first` blocks forever.
    release.set_value();
    ASSERT_FALSE(retry);
    ASSERT_EQ(PGError::RETRY_REQUEST, retry.error());

    ASSERT_TRUE(first.get());

    auto again = _obj_inst->pg_manager()->create_pg(make_info()).get();
    ASSERT_TRUE(again);
}

TEST_F(HomeObjectFixture, CreatePGFailed) {
    set_basic_flip("create_pg_create_repl_dev_error", 1); // simulate create pg repl dev error
    set_basic_flip("create_pg_raft_message_error", 1);    // simulate create pg raft message error

    // test twice to trigger each simulate error
    for (auto i = 0; i < 2; ++i) {
        g_helper->sync();
        auto const pg_id = 1;
        const uint8_t leader_replica_num = 0;
        auto my_replica_num = g_helper->replica_num();
        auto pg_size =
            SISL_OPTIONS["chunks_per_pg"].as< uint64_t >() * SISL_OPTIONS["chunk_size"].as< uint64_t >() * Mi;
        auto name = g_helper->test_name();
        if (leader_replica_num == my_replica_num) {
            auto members = g_helper->members();
            auto info = homeobject::PGInfo(pg_id);
            info.size = pg_size;
            for (const auto& member : members) {
                if (leader_replica_num == member.second) {
                    // by default, leader is the first member
                    info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second), 1});
                } else {
                    info.members.insert(homeobject::PGMember{member.first, name + std::to_string(member.second), 0});
                }
            }
            auto p = _obj_inst->pg_manager()->create_pg(std::move(info)).get();
            ASSERT_FALSE(p);
            ASSERT_EQ(PGError::UNKNOWN, p.error());

            // verify pg resource
            // since pg creation failed, the pg chunks should not exist
            ASSERT_TRUE(_obj_inst->chunk_selector()->m_per_pg_chunks.find(pg_id) ==
                        _obj_inst->chunk_selector()->m_per_pg_chunks.end());
            // wait for repl gc.
            std::this_thread::sleep_for(std::chrono::seconds(70));
            int num_repl = 0;
            _obj_inst->hs_repl_service().iterate_repl_devs([&num_repl](cshared< homestore::ReplDev >&) { num_repl++; });
            LOGINFO("Failed to create pg={} at leader, times {}， num_repl {}", pg_id, i, num_repl);
            ASSERT_EQ(0, num_repl);

        } else {
            auto start_time = std::chrono::steady_clock::now();
            bool res = true;
            // follower need to wait for pg creation
            while (!pg_exist(pg_id)) {
                auto current_time = std::chrono::steady_clock::now();
                auto duration = std::chrono::duration_cast< std::chrono::seconds >(current_time - start_time).count();
                if (duration >= 20) {
                    LOGINFO("Failed to create pg={} at follower", pg_id);
                    res = false;
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            }
            ASSERT_FALSE(res);
        }
    }

    // test create pg successfully
    g_helper->sync();
    auto const pg_id = 1;
    create_pg(pg_id);
    ASSERT_TRUE(pg_exist(pg_id));
    LOGINFO("create pg={} successfully", pg_id);
    restart();
    ASSERT_TRUE(pg_exist(pg_id));
}
#endif

TEST_F(HomeObjectFixture, PGRefreshStatisticsTest) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    g_helper->sync();

    // Create a pg and shard
    pg_id_t pg_id{1};
    create_pg(pg_id);
    auto shard_info = create_shard(pg_id, 64 * Mi, "shard meta");
    auto shard_id = shard_info.id;
    auto s = _obj_inst->shard_manager()->get_shard(shard_id).get();
    ASSERT_TRUE(!!s);
    LOGINFO("Created shard {}", shard_info.id);

    // Put some blobs to populate statistics using put_blobs
    const uint32_t num_active_blobs = 10;
    std::map< pg_id_t, blob_id_t > pg_blob_id;
    pg_blob_id[pg_id] = 0;
    std::map< pg_id_t, std::vector< shard_id_t > > pg_shard_id_vec;
    pg_shard_id_vec[pg_id] = {shard_id};

    auto shard_blob_map = put_blobs(pg_shard_id_vec, num_active_blobs, pg_blob_id);
    LOGINFO("Put {} active blobs", num_active_blobs);

    // Delete some blobs to create tombstones
    const uint32_t num_tombstones = 3;
    for (uint32_t i = 0; i < num_tombstones; ++i) {
        del_blob(pg_id, shard_id, i);
    }
    LOGINFO("Created {} tombstone blobs", num_tombstones);

    // Get PG from _pg_map
    ASSERT_TRUE(_obj_inst->_pg_map.find(pg_id) != _obj_inst->_pg_map.end());
    auto hs_pg = dynamic_cast< HSHomeObject::HS_PG* >(_obj_inst->_pg_map[pg_id].get());
    ASSERT_NE(hs_pg, nullptr);

    // Manually corrupt statistics to simulate inconsistency
    hs_pg->durable_entities_update([](auto& de) {
        de.active_blob_count.store(999, std::memory_order_relaxed);
        de.tombstone_blob_count.store(888, std::memory_order_relaxed);
        de.total_occupied_blk_count.store(777, std::memory_order_relaxed);
    });
    LOGINFO("Corrupted statistics: active=999, tombstone=888, occupied=777");

    // Call refresh_pg_statistics
    _obj_inst->refresh_pg_statistics(pg_id);

    // Verify statistics are corrected (no direct access to durable_entities_)
    // Use PG stats API to verify
    PGStats pg_stats;
    auto res = _obj_inst->pg_manager()->get_stats(pg_id, pg_stats);
    ASSERT_TRUE(res);
    LOGINFO("Statistics after refresh: stats={}", pg_stats.to_string());

    // Verify counts through stats API
    EXPECT_EQ(pg_stats.num_active_objects, num_active_blobs - num_tombstones)
        << "Active blob count should be " << (num_active_blobs - num_tombstones);
    EXPECT_EQ(pg_stats.num_tombstone_objects, num_tombstones) << "Tombstone blob count should be " << num_tombstones;
    EXPECT_GT(pg_stats.used_bytes, 0) << "Used bytes should be greater than 0";

    uint64_t used_bytes_after = pg_stats.used_bytes;

    // corrupt stats again to verify refresh after restart
    hs_pg->durable_entities_update([](auto& de) {
        de.active_blob_count.store(999, std::memory_order_relaxed);
        de.tombstone_blob_count.store(888, std::memory_order_relaxed);
        de.total_occupied_blk_count.store(777, std::memory_order_relaxed);
    });
    LOGINFO("Corrupted statistics: active=999, tombstone=888, occupied=777");

    // Test refresh_pg_statistics after restart (log replay scenario)
    LOGINFO("Testing statistics refresh after restart");
    restart();

    // Get PG after restart
    ASSERT_TRUE(_obj_inst->_pg_map.find(pg_id) != _obj_inst->_pg_map.end());
    hs_pg = dynamic_cast< HSHomeObject::HS_PG* >(_obj_inst->_pg_map[pg_id].get());
    ASSERT_NE(hs_pg, nullptr);

    // Statistics should be preserved after restart
    PGStats pg_stats_restart;
    res = _obj_inst->pg_manager()->get_stats(pg_id, pg_stats_restart);
    ASSERT_TRUE(res);
    LOGINFO("Statistics after restart: stats={}", pg_stats_restart.to_string());

    EXPECT_EQ(pg_stats_restart.num_active_objects, num_active_blobs - num_tombstones)
        << "Active blob count should be preserved after restart";
    EXPECT_EQ(pg_stats_restart.num_tombstone_objects, num_tombstones)
        << "Tombstone blob count should be preserved after restart";
    EXPECT_EQ(pg_stats_restart.used_bytes, used_bytes_after) << "Used bytes should be preserved after restart";
}

TEST_F(HomeObjectFixture, IsPgAliveTest) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    g_helper->sync();

    pg_id_t pg_id{1};
    create_pg(pg_id);

    // alive pg should return true
    EXPECT_TRUE(_obj_inst->is_pg_alive(pg_id));

    // non-existent pg should return false
    EXPECT_FALSE(_obj_inst->is_pg_alive(99));

    _obj_inst->mark_pg_destroyed(pg_id);
    EXPECT_FALSE(_obj_inst->is_pg_alive(pg_id));
}

TEST_F(HomeObjectFixture, DestroyPgResourceCleansUpTest) {
    LOGINFO("HomeObject replica={} setup completed", g_helper->replica_num());
    g_helper->sync();

    pg_id_t pg_id{1};
    create_pg(pg_id);

    auto shard_info = create_shard(pg_id, 64 * Mi, "shard meta");
    auto shard_id = shard_info.id;

    // Record the index table uuid and group_id before destroying
    auto hs_pg = _obj_inst->get_hs_pg(pg_id);
    ASSERT_NE(hs_pg, nullptr);
    auto index_table_uuid_str = boost::uuids::to_string(hs_pg->pg_sb_->index_table_uuid);
    auto group_id = get_group_id(pg_id);

    g_helper->sync();

    // Each replica destroys its local repl_dev. This marks destroy_pending=1 on the repl_dev
    // superblk
    auto ret = HSHomeObject::hs_repl_service().destroy_repl_dev(group_id);
    ASSERT_TRUE(ret == homestore::ReplServiceError::OK || ret == homestore::ReplServiceError::SERVER_NOT_FOUND);

    // for a destroyed repl_dev, the related pg resource should be reclaimed.
    restart();
    verify_pg_destroy(pg_id, index_table_uuid_str, {shard_id});
}
