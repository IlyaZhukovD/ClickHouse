#include <Processors/Transforms/AggregatingWithClusterTransform.h>

#include <Common/Exception.h>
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
    out_header.insert(ColumnWithTypeAndName(nullptr, out_header.getByName(cluster_key_name).type, CLUSTER_ID_COLUMN_NAME));
    return out_header;
}
}

AggregatingWithClusterTransform::AggregatingWithClusterTransform(
    const Block & header,
    UInt64 cluster_distance_,
    const String & cluster_key_name_)
    : ISimpleTransform(
        header,
        appendClusterIdColumn(header, cluster_key_name_),
        false)
    , cluster_distance(cluster_distance_)
    , cluster_key_name(cluster_key_name_)
    , cluster_key_position(header.getPositionByName(cluster_key_name_))
{
}

void AggregatingWithClusterTransform::transform(Chunk & chunk)
{
    if (chunk.getNumRows() == 0)
    {
        chunk.addColumn(getOutputPort().getHeader().getByName(CLUSTER_ID_COLUMN_NAME).type->createColumn());
        return;
    }

    const auto & cluster_key_column = *chunk.getColumns()[cluster_key_position];
    MutableColumnPtr cluster_id_column = getOutputPort().getHeader().getByName(CLUSTER_ID_COLUMN_NAME).type->createColumn();

    for (size_t row = 0; row < chunk.getNumRows(); ++row)
    {
        if (cluster_key_column.isNullAt(row))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "WITH CLUSTER key '{}' cannot contain NULL values", cluster_key_name);

        const Float64 current_value = cluster_key_column.getFloat64(row);
        const bool starts_new_cluster = !has_previous_value || (current_value - previous_value) > static_cast<Float64>(cluster_distance);

        if (starts_new_cluster)
            cluster_key_column.get(row, current_cluster_id);

        cluster_id_column->insert(current_cluster_id);
        previous_value = current_value;
        has_previous_value = true;
    }

    chunk.addColumn(std::move(cluster_id_column));
}

}
