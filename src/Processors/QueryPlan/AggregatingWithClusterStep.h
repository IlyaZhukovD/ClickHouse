#pragma once

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/SelectQueryInfo.h>
#include <Core/Names.h>

namespace DB
{

/// Aggregation with cluster bucketing. Groups data into buckets before aggregating.
class AggregatingWithClusterStep : public ITransformingStep
{
public:
    AggregatingWithClusterStep(
        const SharedHeader & input_header_,
        UInt64 cluster_distance_,
        const String & cluster_key_name_,
        size_t max_threads_,
        size_t output_streams_);
        
    String getName() const override { return "AggregatingWithCluster"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings &) const override;
    void describePipeline(FormatSettings & settings) const override;

    UInt64 getClusterDistance() const { return cluster_distance; }
    const String & getClusterKeyName() const { return cluster_key_name; }

    void updateOutputHeader() override;

    bool isSerializable() const override { return false; }

    QueryPlanStepPtr clone() const override;

    bool hasCorrelatedExpressions() const override { return false; }

private:
    UInt64 cluster_distance;
    String cluster_key_name;
    size_t max_threads = 0;
    size_t output_streams = 1;
};

}
