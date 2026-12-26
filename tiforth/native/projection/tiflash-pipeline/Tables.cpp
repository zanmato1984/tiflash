#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <TiDB/Schema/TiDB.h>
#include <tipb/select.pb.h>

#include "../tiflash/NativeBlocks.h"
#include "Tables.h"

namespace DB::TiForthProjectionPipeline
{
using TiForthBlocks::require;

Table readTable(Int64 id, simdjson::dom::element fixture)
{
    Table table{id, {}, {}};
    for (auto column : fixture["columns"].get_array().value())
    {
        const auto decl = column.get_string().value();
        const auto space = decl.find(" BIGINT");
        require(space != std::string_view::npos, "invalid fixture column");
        auto suffix = decl.substr(space + 7);
        int width = 20;
        if (!suffix.empty() && suffix.front() == '(')
        {
            const auto close = suffix.find(')');
            require(close != std::string_view::npos, "invalid BIGINT display width");
            width = std::stoi(String(suffix.substr(1, close - 1)));
            suffix.remove_prefix(close + 1);
        }
        const bool nullable = suffix != " NOT NULL";
        const bool unsigned_type = suffix == " UNSIGNED";
        require(suffix.empty() || !nullable || unsigned_type, "unsupported table declaration");
        DataTypePtr type
            = unsigned_type ? DataTypePtr(std::make_shared<DataTypeUInt64>()) : std::make_shared<DataTypeInt64>();
        if (nullable)
            type = makeNullable(type);
        table.header.insert({type->createColumn(), type, String(decl.substr(0, space))});
        auto & pb = table.types.emplace_back();
        pb.set_tp(TiDB::TypeLongLong);
        pb.set_flag(
            (nullable ? 0 : TiDB::ColumnFlagNotNull | TiDB::ColumnFlagNoDefaultValue)
            | (unsigned_type ? TiDB::ColumnFlagUnsigned : 0));
        pb.set_flen(width);
    }
    return table;
}

void appendFixtureRow(const Block & header, MutableColumns & values, simdjson::dom::element row)
{
    auto cells = row.get_array().value();
    require(cells.size() == header.columns(), "wrong fixture row width");
    size_t i = 0;
    for (auto cell : cells)
    {
        const auto & field = header.getByPosition(i);
        if (cell.is_null())
        {
            require(field.type->isNullable(), "NULL in NOT NULL source field");
            values[i]->insertDefault();
        }
        else if (removeNullable(field.type)->getTypeId() == TypeIndex::UInt64)
            values[i]->insert(static_cast<UInt64>(cell.get_uint64().value()));
        else
            values[i]->insert(static_cast<Int64>(cell.get_int64().value()));
        ++i;
    }
}

tipb::DAGRequest requestFor(const String & name, const Table & table)
{
    auto col = [&](const char * column) {
        auto i = table.header.getPositionByName(column);
        tipb::Expr e;
        e.set_tp(tipb::ColumnRef);
        *e.mutable_field_type() = table.types.at(i);
        WriteBufferFromOwnString encoded;
        encodeDAGInt64(i, encoded);
        e.set_val(encoded.releaseStr());
        return e;
    };
    auto call = [](tipb::ScalarFuncSig sig, tipb::Expr left, tipb::Expr right) {
        tipb::Expr e;
        e.set_tp(tipb::ScalarFunc);
        e.set_sig(sig);
        auto & type = *e.mutable_field_type();
        // The original catalog/TiKV request declares every predicate as signed binary BIGINT(1).
        type.set_tp(TiDB::TypeLongLong);
        type.set_flag(TiDB::ColumnFlagBinary);
        type.set_flen(1);
        *e.add_children() = std::move(left);
        *e.add_children() = std::move(right);
        return e;
    };
    auto lt = [&](const char * left, const char * right) {
        return call(tipb::LTInt, col(left), col(right));
    };
    std::vector<tipb::Expr> exprs;
    if (name == "repeated_column")
        exprs = {col("b"), lt("a", "b"), col("b")};
    else if (name == "reordered")
        exprs = {lt("b", "a"), col("c"), lt("a", "b"), col("a")};
    else if (name == "same_operand")
        exprs = {lt("a", "a")};
    else if (name == "nonnull_operands")
        exprs = {lt("c", "c")};
    else if (name == "one_nullable_operand")
        exprs = {lt("a", "c"), lt("c", "b")};
    else if (name == "nested_and")
        exprs = {col("id"), call(tipb::LogicalAnd, lt("a", "b"), lt("c", "d"))};
    else if (name == "unsupported_term")
        exprs = {lt("a", "b"), col("b"), call(tipb::GTInt, col("a"), col("b"))};
    else if (name == "mixed_signedness")
        exprs = {lt("a", "u"), col("u")};
    else
        throw std::runtime_error("unexpected projection fixture");
    tipb::DAGRequest request;
    auto * project = request.mutable_root_executor();
    project->set_tp(tipb::TypeProjection);
    project->set_executor_id("project");
    auto * pb = project->mutable_projection();
    for (size_t i = 0; i < exprs.size(); ++i)
    {
        *pb->add_exprs() = std::move(exprs[i]);
        request.add_output_offsets(i);
    }
    auto * scan = pb->mutable_child();
    scan->set_tp(tipb::TypeTableScan);
    scan->set_executor_id("scan");
    auto * table_scan = scan->mutable_tbl_scan();
    table_scan->set_table_id(table.id);
    for (size_t i = 0; i < table.types.size(); ++i)
    {
        auto * info = table_scan->add_columns();
        info->set_column_id(i + 1);
        info->set_tp(table.types[i].tp());
        info->set_columnlen(table.types[i].flen());
        info->set_flag(table.types[i].flag());
    }
    return request;
}
} // namespace DB::TiForthProjectionPipeline
