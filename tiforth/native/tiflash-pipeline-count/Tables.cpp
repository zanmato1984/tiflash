#include <Flash/Coprocessor/DAGCodec.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <TiDB/Schema/TiDB.h>

#include "State.h"

namespace DB::TiForthCount
{
tipb::DAGRequest requestFor(const Table & table, bool count_key, CountOutput output)
{
    tipb::DAGRequest request;
    auto * root = request.mutable_root_executor();
    root->set_tp(tipb::TypeAggregation);
    root->set_executor_id("aggregate");
    auto * agg = root->mutable_aggregation();
    auto * group = agg->add_group_by();
    group->set_tp(tipb::ColumnRef);
    const auto slot = table.header.getPositionByName("stored_group");
    WriteBufferFromOwnString encoded;
    encodeDAGInt64(slot, encoded);
    group->set_val(encoded.releaseStr());
    auto * key_type = group->mutable_field_type();
    key_type->set_tp(TiDB::TypeLongLong);
    key_type->set_flag(table.header.getByPosition(slot).type->isNullable() ? 0 : TiDB::ColumnFlagNotNull);
    key_type->set_flen(20);
    auto * count = agg->add_agg_func();
    count->set_tp(tipb::Count);
    count->set_aggfuncmode(tipb::AggFunctionMode::CompleteMode);
    *count->mutable_field_type() = *key_type;
    count->mutable_field_type()->set_flag(TiDB::ColumnFlagNotNull | TiDB::ColumnFlagUnsigned);
    if (count_key)
        *count->add_children() = *group;
    auto * child = agg->mutable_child();
    child->set_tp(tipb::TypeTableScan);
    child->set_executor_id("scan");
    auto * scan = child->mutable_tbl_scan();
    scan->set_table_id(table.id);
    for (size_t i = 0; i < table.header.columns(); ++i)
    {
        auto * column = scan->add_columns();
        // The native ExecutorTest MockStorage assigns zero-based IDs.
        column->set_column_id(i);
        column->set_tp(key_type->tp());
        column->set_flag(table.header.getByPosition(i).type->isNullable() ? 0 : TiDB::ColumnFlagNotNull);
        column->set_columnlen(key_type->flen());
    }
    // The aggregation protobuf describes aggregates first and grouping columns last.
    if (output == CountOutput::KeyCount)
    {
        request.add_output_offsets(1);
        request.add_output_offsets(0);
        return request;
    }

    const auto count_type = count->field_type();
    const auto group_type = *key_type;
    tipb::Executor aggregate;
    aggregate.Swap(root);
    root->set_tp(tipb::TypeProjection);
    root->set_executor_id("count_projection");
    auto * projection = root->mutable_projection();
    projection->mutable_child()->Swap(&aggregate);
    auto column = [](int64_t offset, const tipb::FieldType & type) {
        tipb::Expr expr;
        expr.set_tp(tipb::ColumnRef);
        *expr.mutable_field_type() = type;
        WriteBufferFromOwnString bytes;
        encodeDAGInt64(offset, bytes);
        expr.set_val(bytes.releaseStr());
        return expr;
    };
    if (output == CountOutput::Reordered)
    {
        *projection->add_exprs() = column(0, count_type);
        *projection->add_exprs() = column(1, group_type);
        *projection->add_exprs() = column(0, count_type);
    }
    else
    {
        *projection->add_exprs() = column(1, group_type);
        auto * plus = projection->add_exprs();
        plus->set_tp(tipb::ScalarFunc);
        plus->set_sig(tipb::PlusInt);
        *plus->mutable_field_type() = count_type;
        *plus->add_children() = column(0, count_type);
        auto * one = plus->add_children();
        one->set_tp(tipb::Int64);
        *one->mutable_field_type() = group_type;
        WriteBufferFromOwnString bytes;
        encodeDAGInt64(1, bytes);
        one->set_val(bytes.releaseStr());
    }
    for (int i = 0; i < projection->exprs_size(); ++i)
        request.add_output_offsets(i);
    return request;
}
} // namespace DB::TiForthCount
