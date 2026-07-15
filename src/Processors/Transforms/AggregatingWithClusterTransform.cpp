#include <Processors/Transforms/AggregatingWithClusterTransform.h>

#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <fmt/format.h>
#include <Core/Block.h>
#include <Core/ColumnsWithTypeAndName.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
constexpr auto CLUSTER_ID_COLUMN_NAME = "__cluster_id";

Block appendClusterIdColumn(const Block & header, const String & cluster_key_name)
{
    Block out_header = header;
    auto cluster_id_type = out_header.getByName(cluster_key_name).type;
    out_header.insert(ColumnWithTypeAndName(cluster_id_type->createColumn(), cluster_id_type, CLUSTER_ID_COLUMN_NAME));
    return out_header;
}
}

AggregatingWithClusterTransform::AggregatingWithClusterTransform(
    SharedHeader header,
    UInt64 cluster_distance_,
    const String & cluster_key_name_,
    size_t max_threads)
    : IProcessor(InputPorts{header}, OutputPorts{appendClusterIdColumn(*header, cluster_key_name_)})
    , cluster_distance(cluster_distance_)
    , cluster_key_name(cluster_key_name_)
    , cluster_key_position(header->getPositionByName(cluster_key_name_))
    , max_in_flight(std::max<size_t>(1, max_threads))
    , output_header(std::make_shared<const Block>(appendClusterIdColumn(*header, cluster_key_name_)))
    , pool(
        CurrentMetrics::AggregatingWithClusterThreads,
        CurrentMetrics::AggregatingWithClusterThreadsActive,
        CurrentMetrics::AggregatingWithClusterThreadsScheduled,
        max_in_flight)
{
    setDescription(fmt::format("(up to {} worker threads)", max_in_flight));
}

AggregatingWithClusterTransform::~AggregatingWithClusterTransform()
{
    try
    {
        pool.wait();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

AggregatingWithClusterTransform::ChunkResult AggregatingWithClusterTransform::processChunk(Chunk chunk) const
{
    ChunkResult result;
    result.chunk = std::move(chunk);

    if (result.chunk.getNumRows() == 0)
    {
        result.chunk.addColumn(output_header->getByName(CLUSTER_ID_COLUMN_NAME).type->createColumn());
        result.meta.has_rows = false;
        return result;
    }

    const auto & cluster_key_column = *result.chunk.getColumns()[cluster_key_position];
    MutableColumnPtr cluster_id_column = output_header->getByName(CLUSTER_ID_COLUMN_NAME).type->createColumn();

    Field current_cluster_id;
    bool has_previous = false;
    Float64 previous = 0;
    bool first_cluster_done = false;
    result.meta.first_cluster_size = 0;

    const size_t num_rows = result.chunk.getNumRows();
    for (size_t row = 0; row < num_rows; ++row)
    {
        if (cluster_key_column.isNullAt(row))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "WITH CLUSTER key '{}' cannot contain NULL values", cluster_key_name);

        const Float64 current_value = cluster_key_column.getFloat64(row);
        const bool starts_new_cluster = !has_previous || (current_value - previous) > static_cast<Float64>(cluster_distance);

        if (starts_new_cluster)
            cluster_key_column.get(row, current_cluster_id);

        cluster_id_column->insert(current_cluster_id);

        if (row == 0)
        {
            result.meta.first_value = current_value;
            result.meta.first_cluster_size = 1;
        }
        else if (!first_cluster_done)
        {
            if (starts_new_cluster)
                first_cluster_done = true;
            else
                ++result.meta.first_cluster_size;
        }

        result.meta.last_value = current_value;
        result.meta.last_cluster_id = current_cluster_id;

        previous = current_value;
        has_previous = true;
    }

    result.meta.has_rows = true;
    result.chunk.addColumn(std::move(cluster_id_column));
    return result;
}

Chunk AggregatingWithClusterTransform::finalizeChunk(ChunkResult result)
{
    if (result.meta.has_rows && has_previous_value)
    {
        const bool merge_cluster = (result.meta.first_value - previous_value) <= static_cast<Float64>(cluster_distance);
        if (merge_cluster)
        {
            const size_t num_rows = result.chunk.getNumRows();
            MutableColumns columns = result.chunk.mutateColumns();
            auto & cluster_id_column = columns.back();
            auto merged_cluster_column = cluster_id_column->cloneEmpty();

            const size_t first_cluster_size = result.meta.first_cluster_size;
            chassert(first_cluster_size <= num_rows);

            for (size_t row = 0; row < first_cluster_size; ++row)
                merged_cluster_column->insert(previous_cluster_id);

            if (num_rows > first_cluster_size)
                merged_cluster_column->insertRangeFrom(*cluster_id_column, first_cluster_size, num_rows - first_cluster_size);

            columns.back() = std::move(merged_cluster_column);
            result.chunk.setColumns(std::move(columns), num_rows);

            if (first_cluster_size == num_rows)
                result.meta.last_cluster_id = previous_cluster_id;
        }
    }

    if (result.meta.has_rows)
    {
        previous_value = result.meta.last_value;
        previous_cluster_id = result.meta.last_cluster_id;
        has_previous_value = true;
    }

    return std::move(result.chunk);
}

void AggregatingWithClusterTransform::scheduleChunk(Chunk chunk)
{
    const size_t index = next_input_index++;
    in_flight.fetch_add(1, std::memory_order_relaxed);

    try
    {
        auto chunk_holder = std::make_shared<Chunk>(std::move(chunk));
        pool.scheduleOrThrowOnError([this, index, chunk_holder]() mutable
        {
            try
            {
                auto result = processChunk(std::move(*chunk_holder));
                {
                    std::lock_guard lock(mutex);
                    ready_results.emplace(index, std::move(result));
                }
            }
            catch (...)
            {
                std::lock_guard lock(mutex);
                if (!background_exception)
                    background_exception = std::current_exception();
            }

            in_flight.fetch_sub(1, std::memory_order_relaxed);
#if defined(OS_LINUX)
            event_fd.write();
#endif
        });
    }
    catch (...)
    {
        in_flight.fetch_sub(1, std::memory_order_relaxed);
        throw;
    }
}

bool AggregatingWithClusterTransform::tryPopReadyResult(ChunkResult & result)
{
    std::lock_guard lock(mutex);
    auto it = ready_results.find(next_output_index);
    if (it == ready_results.end())
        return false;

    result = std::move(it->second);
    ready_results.erase(it);
    ++next_output_index;
    return true;
}

void AggregatingWithClusterTransform::rethrowIfException()
{
    std::exception_ptr exception;
    {
        std::lock_guard lock(mutex);
        exception = background_exception;
    }

    if (exception)
        std::rethrow_exception(exception);
}

IProcessor::Status AggregatingWithClusterTransform::prepare()
{
    rethrowIfException();

    auto & input = inputs.front();
    auto & output = outputs.front();

    while (true)
    {
        if (output.isFinished())
        {
            input.close();
            return Status::Finished;
        }

        if (pending_output)
        {
            if (!output.canPush())
                return Status::PortFull;

            output.push(std::move(*pending_output));
            pending_output.reset();
            continue;
        }

        ChunkResult ready_result;
        if (tryPopReadyResult(ready_result))
        {
            Chunk out_chunk = finalizeChunk(std::move(ready_result));
            if (!output.canPush())
            {
                pending_output = std::move(out_chunk);
                return Status::PortFull;
            }

            output.push(std::move(out_chunk));
            continue;
        }

        if (!input_finished && in_flight.load(std::memory_order_relaxed) < max_in_flight)
        {
            if (input.isFinished())
            {
                input_finished = true;
                continue;
            }

            input.setNeeded();
            if (!input.hasData())
                return Status::NeedData;

            scheduleChunk(input.pull());
            continue;
        }

        if (input.isFinished())
            input_finished = true;

        if (input_finished && in_flight.load(std::memory_order_relaxed) == 0)
        {
            output.finish();
            return Status::Finished;
        }

        if (in_flight.load(std::memory_order_relaxed) > 0)
            return Status::Async;

        return Status::NeedData;
    }
}

void AggregatingWithClusterTransform::work()
{
}

int AggregatingWithClusterTransform::schedule()
{
#if defined(OS_LINUX)
    return event_fd.fd;
#else
    return -1;
#endif
}

void AggregatingWithClusterTransform::onAsyncJobReady()
{
#if defined(OS_LINUX)
    event_fd.read();
#endif
}

}
