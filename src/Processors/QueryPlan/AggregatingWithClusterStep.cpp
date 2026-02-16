#include <Processors/QueryPlan/AggregatingWithClusterStep.h>
#include <Processors/Transforms/AggregatingWithClusterTransform.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>
#include <Common/Exception.h>
#include <IO/Operators.h>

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
    Block output = header;
    output.insert(ColumnWithTypeAndName(nullptr, output.getByName(cluster_key_name).type, CLUSTER_ID_COLUMN_NAME));
    return output;
}
}

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = true,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

AggregatingWithClusterStep::AggregatingWithClusterStep(
    const SharedHeader & input_header_,
    UInt64 cluster_distance_,
    const String & cluster_key_name_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(appendClusterIdColumn(*input_header_, cluster_key_name_)),
        getTraits())
    , cluster_distance(cluster_distance_)
    , cluster_key_name(cluster_key_name_)
{
    if (!input_header_->has(cluster_key_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "WITH CLUSTER key '{}' is not found in input header", cluster_key_name);
}

void AggregatingWithClusterStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    pipeline.resize(1);

    pipeline.addSimpleTransform([this](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
    {
        if (stream_type != QueryPipelineBuilder::StreamType::Main)
            return nullptr;

        return std::make_shared<AggregatingWithClusterTransform>(
            *header,
            cluster_distance,
            cluster_key_name);
    });
}

void AggregatingWithClusterStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(appendClusterIdColumn(*input_headers.front(), cluster_key_name));
}

void AggregatingWithClusterStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Expression", "Aggregating with cluster");
}

void AggregatingWithClusterStep::describeActions(FormatSettings &) const
{
}

void AggregatingWithClusterStep::describePipeline(FormatSettings & settings) const
{
    settings.out << "Aggregating with cluster distance " << cluster_distance << " on key " << cluster_key_name;
}

QueryPlanStepPtr AggregatingWithClusterStep::clone() const
{
    return std::make_unique<AggregatingWithClusterStep>(
        input_headers.front(),
        cluster_distance,
        cluster_key_name);
}

void registerAggregatingWithClusterStep(QueryPlanStepRegistry & registry)
{
    /// Serialization is disabled for this step.
    (void)registry;
}

}
