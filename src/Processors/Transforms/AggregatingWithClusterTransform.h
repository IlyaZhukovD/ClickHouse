#pragma once

#include <Interpreters/Aggregator.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Chunk.h>
#include <Core/Names.h>
#include <Core/Field.h>

namespace DB
{

class AggregatingWithClusterTransform : public ISimpleTransform
{
public:
    AggregatingWithClusterTransform(
        const Block & header,
        UInt64 cluster_distance,
        const String & cluster_key_name);

    String getName() const override { return "AggregatingWithClusterTransform"; }
    void transform(Chunk & chunk) override;

private:
    UInt64 cluster_distance;
    String cluster_key_name;
    size_t cluster_key_position;

    bool has_previous_value = false;
    Float64 previous_value = 0;
    Field current_cluster_id;
};

}
