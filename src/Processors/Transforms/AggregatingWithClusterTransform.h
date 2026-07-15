#pragma once

#include <Core/Field.h>
#include <Core/Names.h>
#include <Processors/Chunk.h>
#include <Processors/Port.h>
#include <Processors/IProcessor.h>
#include <Common/EventFD.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>

#include <atomic>
#include <algorithm>
#include <map>
#include <mutex>
#include <optional>

namespace CurrentMetrics
{
    extern const Metric AggregatingWithClusterThreads;
    extern const Metric AggregatingWithClusterThreadsActive;
    extern const Metric AggregatingWithClusterThreadsScheduled;
}

namespace DB
{
class AggregatingWithClusterTransform : public IProcessor
{
public:
    AggregatingWithClusterTransform(
        SharedHeader header,
        UInt64 cluster_distance,
        const String & cluster_key_name,
        size_t max_threads);
    ~AggregatingWithClusterTransform() override;

    String getName() const override { return "AggregatingWithClusterTransform"; }
    Status prepare() override;
    void work() override;
    int schedule() override;
    void onAsyncJobReady() override;

private:
    struct ChunkMeta
    {
        bool has_rows = false;
        Float64 first_value = 0;
        Float64 last_value = 0;
        size_t first_cluster_size = 0;
        Field last_cluster_id;
    };

    struct ChunkResult
    {
        Chunk chunk;
        ChunkMeta meta;
    };

    ChunkResult processChunk(Chunk chunk) const;
    Chunk finalizeChunk(ChunkResult result);
    void scheduleChunk(Chunk chunk);
    bool tryPopReadyResult(ChunkResult & result);
    void rethrowIfException();

    UInt64 cluster_distance;
    String cluster_key_name;
    size_t cluster_key_position;
    size_t max_in_flight;

    SharedHeader output_header;

    ThreadPool pool;

    std::atomic<size_t> in_flight{0};
    size_t next_input_index = 0;
    size_t next_output_index = 0;
    bool input_finished = false;

    std::mutex mutex;
    std::map<size_t, ChunkResult> ready_results;
    std::exception_ptr background_exception;

    std::optional<Chunk> pending_output;

    bool has_previous_value = false;
    Float64 previous_value = 0;
    Field previous_cluster_id;

#if defined(OS_LINUX)
    EventFD event_fd;
#endif
};

}
