#pragma once

#include <Core/Block.h>
#include <simdjson.h>
#include <tipb/select.pb.h>

namespace DB::TiForthProjectionPipeline
{
struct Table
{
    Int64 id;
    Block header;
    std::vector<tipb::FieldType> types;
};
Table readTable(Int64 id, simdjson::dom::element fixture);
void appendFixtureRow(const Block & header, MutableColumns & values, simdjson::dom::element row);
tipb::DAGRequest requestFor(const String &, const Table &);
}
