// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// BoundDiagnostic.h pulls in simdjson, which must precede the `eq` macro
// that TestUtils/mockExecutor.h defines.
// clang-format off
#include "../../../../tiforth/native/tiflash-bound/BoundDiagnostic.h"
#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"
// clang-format on

#include <Common/FieldVisitors.h>
#include <Common/TiFlashException.h>
#include <Common/hex.h>
#include <DataTypes/DataTypeNullable.h>
#include <Debug/MockStorage.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Coprocessor/DAGDriver.h>
#include <Flash/Coprocessor/collectOutputFieldTypes.h>
#include <Flash/Executor/PipelineExecutor.h>
#include <Flash/Statistics/traverseExecutors.h>
#include <Flash/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>
#include <TiDB/Decode/TypeMapping.h>
#include <TiDB/Schema/TiDB.h>

#include <cmath>
#include <cstdlib>
#include <ext/scope_guard.h>
#include <fstream>
#include <map>

namespace DB::tests
{
// Runs storage requests with the TiForth switch off and on, and writes what
// each run returned. TiForth's plan_replay.py makes the requests from Go's
// plans, runs this test and compares the results with Go's.
//
// The input is {"plans": [{"id", "dag_hex", "tables": [table]}]}, where a table
// is {"table_id", "columns": [{"name", "info_hex"}], "rows"}. `info_hex` is a
// tipb::ColumnInfo. The columns that the scan reads come first, in its order.
// The output has one JSON object per line and plan: {"id", "off", "on"}.
class TiForthPlanReplayTest : public ExecutorTest
{
protected:
    using Object = Poco::JSON::Object;
    using Array = Poco::JSON::Array;
    using Json = simdjson::dom::element;

    void SetUp() override
    {
        ExecutorTest::SetUp();
        enablePipeline(true);
        // Several pages per plan.
        context.context->setSetting("max_block_size", Field(UInt64{32}));
        context.context->setSetting("tiforth_route_receipt", Field(UInt64{1}));
    }

    static const char * path(const char * variable)
    {
        const auto * value = std::getenv(variable);
        RUNTIME_CHECK_MSG(value && *value, "{} is required", variable);
        return value;
    }

    static String bytes(Json hex)
    {
        const auto digits = hex.get_string().value();
        RUNTIME_CHECK(digits.size() % 2 == 0, digits.size());
        String result;
        result.reserve(digits.size() / 2);
        for (size_t pos = 0; pos < digits.size(); pos += 2)
            result.push_back(unhex2(digits.data() + pos));
        return result;
    }

    static String hexBytes(const String & bytes)
    {
        String result(bytes.size() * 2, '0');
        for (size_t i = 0; i < bytes.size(); ++i)
            writeHexByteLowercase(static_cast<UInt8>(bytes[i]), result.data() + 2 * i);
        return result;
    }

    static void appendFloat(Array & output, Float64 value)
    {
        if (std::isfinite(value))
            output.add(value);
        else if (std::isnan(value))
            output.add(String("NaN"));
        else
            output.add(String(value < 0 ? "-Infinity" : "Infinity"));
    }

    static void appendValue(Array & output, const Field & value)
    {
        switch (value.getType())
        {
        case Field::Types::Null:
            output.add(Poco::Dynamic::Var());
            break;
        case Field::Types::String:
            output.add(hexBytes(value.safeGet<String>()));
            break;
        case Field::Types::Int64:
            output.add(static_cast<Poco::Int64>(value.safeGet<Int64>()));
            break;
        case Field::Types::Float64:
            appendFloat(output, value.safeGet<Float64>());
            break;
        case Field::Types::Array:
        {
            Array::Ptr values = new Array;
            for (const auto & item : value.safeGet<DB::Array>())
                appendFloat(*values, item.safeGet<Float64>());
            output.add(values);
            break;
        }
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
            // The decimal text at the column's scale, e.g. "-2.4" for DECIMAL(9,1).
            output.add(applyVisitor(FieldVisitorToString(false), value));
            break;
        default:
            output.add(static_cast<Poco::UInt64>(value.safeGet<UInt64>()));
        }
    }

    static void appendRows(const Block & block, Array & output)
    {
        for (size_t i = 0; i < block.rows(); ++i)
        {
            Array::Ptr row = new Array;
            for (const auto & column : block.getColumnsWithTypeAndName())
                appendValue(*row, (*column.column)[i]);
            output.add(row);
        }
    }

    static void insert(IColumn & column, TypeIndex type, Json value)
    {
        if (value.is_null())
            column.insertDefault();
        else if (value.is_string())
            column.insert(Field(bytes(value)));
        else if (type == TypeIndex::Float32 || type == TypeIndex::Float64)
            column.insert(Field(value.get_double().value()));
        else if (type == TypeIndex::Array)
        {
            DB::Array vector;
            for (auto item : value.get_array().value())
                vector.emplace_back(item.get_double().value());
            column.insert(Field(vector));
        }
        else if (type == TypeIndex::UInt64 || type == TypeIndex::MyDateTime || type == TypeIndex::MyDate)
            column.insert(Field(value.get_uint64().value()));
        else
            column.insert(Field(value.get_int64().value()));
    }

    struct Stored
    {
        Int64 table_id;
        std::map<Int64, Int64> column_ids; // from the request's IDs
    };

    Stored store(Json table)
    {
        Stored stored;
        MockColumnInfoVec schema;
        ColumnsWithTypeAndName columns;
        std::vector<TypeIndex> types;
        for (auto column : table["columns"].get_array().value())
        {
            tipb::ColumnInfo info;
            RUNTIME_CHECK(info.ParseFromString(bytes(column["info_hex"].value())));
            const String name{column["name"].get_string().value()};
            const auto type = getDataTypeByColumnInfoForComputingLayer(TiDB::toTiDBColumnInfo(info));
            // MockStorage numbers the columns of a table from zero.
            RUNTIME_CHECK(stored.column_ids.emplace(info.column_id(), columns.size()).second, info.column_id());
            schema.push_back({name, static_cast<TiDB::TP>(info.tp()), type->isNullable()});
            columns.push_back({nullptr, type, name});
            types.push_back(removeNullable(type)->getTypeId());
        }
        MutableColumns data;
        for (const auto & column : columns)
            data.push_back(column.type->createColumn());
        for (auto row : table["rows"].get_array().value())
        {
            size_t slot = 0;
            for (auto value : row.get_array().value())
            {
                insert(*data.at(slot), types.at(slot), value);
                ++slot;
            }
            RUNTIME_CHECK(slot == data.size(), slot, data.size());
        }
        for (size_t slot = 0; slot < data.size(); ++slot)
            columns[slot].column = std::move(data[slot]);
        const auto name = fmt::format("plan_{}", ++sequence);
        context.addMockTable(
            "tiforth",
            name,
            schema,
            columns,
            /*concurrency_hint=*/1);
        stored.table_id = context.mockStorage()->getTableInfo("tiforth." + name).id;
        return stored;
    }

    // Points every scan at the stored table. Nothing else in the request changes.
    static void read(tipb::DAGRequest & request, const std::map<Int64, Stored> & tables)
    {
        traverseExecutors(&request, [&](const tipb::Executor & node) {
            if (node.has_tbl_scan())
            {
                // The request is ours and stays in place.
                auto & scan = *const_cast<tipb::Executor &>(node).mutable_tbl_scan();
                const auto & stored = tables.at(scan.table_id());
                scan.set_table_id(stored.table_id);
                for (auto & column : *scan.mutable_columns())
                    column.set_column_id(stored.column_ids.at(column.column_id()));
            }
            return true;
        });
    }

    Context queryContext(bool enabled)
    {
        Context query = *context.context;
        query.setSetting("tiforth_enabled", Field(UInt64(enabled)));
        query.getClientInfo().current_query_id.clear();
        query.setCurrentQueryId(fmt::format("plan_replay:{}", ++sequence));
        return query;
    }

    static Object::Ptr diagnostic(const Poco::Dynamic::Var & code, const String & message)
    {
        Object::Ptr result = new Object;
        result->set("code", code);
        // A MySQL message can hold bytes that are not UTF-8.
        result->set("message_hex", hexBytes(message));
        return result;
    }

    static Object::Ptr describe(const std::exception_ptr & failure)
    {
        try
        {
            std::rethrow_exception(failure);
        }
        catch (const TiFlashException & error)
        {
            return diagnostic(error.getError().standardName(), error.displayText());
        }
        catch (const DB::Exception & error)
        {
            return diagnostic(error.code(), error.message());
        }
    }

    Object::Ptr run(const tipb::DAGRequest & plan, bool enabled)
    {
        auto query = queryContext(enabled);
        auto request = plan;
        DAGContext dag(request, query.getCurrentQueryId(), /*concurrency=*/1);
        TiFlashTestEnv::setUpTestContext(query, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        SCOPE_EXIT({ query.setDAGContext(nullptr); });
        SCOPE_EXIT({ CurrentMemoryTracker::submitLocalDeltaMemory(); });
        TiForthBound::ReceiptProbe probe;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });

        Object::Ptr arm = new Object;
        Array::Ptr fields = new Array, rows = new Array, pages = new Array;
        std::exception_ptr failure;
        account = nullptr;
        try
        {
            auto executor = queryExecute(query, /*internal=*/false);
            account = query.getProcessListElement()->getMemoryTrackerPtr();
            RUNTIME_CHECK(dynamic_cast<PipelineExecutor *>(executor.get()));
            for (const auto & column : executor->getSampleBlock())
            {
                Object::Ptr field = new Object;
                field->set("name_hex", hexBytes(column.name));
                field->set("type", column.type->getName());
                field->set("nullable", column.type->isNullable());
                fields->add(field);
            }
            arm->set("planned", true);
            executor
                ->execute([&](const Block & block) {
                    pages->add(Poco::UInt64(block.rows()));
                    appendRows(block, *rows);
                })
                .verify();
        }
        catch (const DB::Exception &)
        {
            failure = std::current_exception();
        }
        arm->set("fields", fields);
        arm->set("rows", rows);
        arm->set("page_rows", pages);
        arm->set("error", failure ? Poco::Dynamic::Var(describe(failure)) : Poco::Dynamic::Var());

        Array::Ptr declared = new Array;
        const auto outputs = collectOutputFieldTypes(request);
        for (const auto offset : request.output_offsets())
            declared->add(hexBytes(outputs.at(offset).SerializeAsString()));
        arm->set("declared_hex", declared);

        std::vector<tipb::Error> recorded;
        dag.consumeWarnings(recorded);
        Array::Ptr warnings = new Array;
        for (const auto & warning : recorded)
            warnings->add(diagnostic(warning.code(), TiForthBound::mysqlMessage(warning)));
        arm->set("warnings", warnings);
        arm->set("warning_count", Poco::UInt64(dag.getWarningCount()));
        arm->set("warning_capacity", Poco::UInt64(getMaxErrorCount(request)));

        Object::Ptr executor_rows = new Object;
        for (const auto & [id, lanes] : dag.getOperatorProfileInfosMap())
        {
            size_t count = 0;
            for (const auto & lane : lanes)
                count += lane->rows;
            executor_rows->set(id, Poco::UInt64(count));
        }
        arm->set("executor_rows", executor_rows);

        Array::Ptr routes = new Array;
        {
            std::lock_guard lock(probe.mutex);
            for (const auto & record : probe.records)
                routes->add(record);
        }
        arm->set("routes", routes);
        return arm;
    }

    // What a client of the coprocessor receives. This is a query of its own, with
    // its own account: the thread's releases must have reached the last run's.
    String response(const tipb::DAGRequest & plan)
    {
        auto query = queryContext(true);
        auto request = plan;
        DAGContext dag(request, query.getCurrentQueryId(), /*concurrency=*/1);
        TiFlashTestEnv::setUpTestContext(query, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        SCOPE_EXIT({ query.setDAGContext(nullptr); });
        SCOPE_EXIT({ CurrentMemoryTracker::submitLocalDeltaMemory(); });
        tipb::SelectResponse result;
        DAGDriver<DAGRequestKind::Cop> driver(query, request.start_ts_fallback(), 0, &result);
        driver.execute();
        return result.SerializeAsString();
    }

    // The memory account of the last run.
    MemoryTrackerPtr account;

private:
    size_t sequence = 0;
};

// Needs its input and output files, so plan_replay.py runs it.
TEST_F(TiForthPlanReplayTest, DISABLED_RunsEveryPlan)
{
    simdjson::dom::parser parser;
    const auto input = parser.load(path("TIFORTH_PLAN_REPLAY_INPUT")).value();
    std::ofstream output(path("TIFORTH_PLAN_REPLAY_OUTPUT"));
    for (auto plan : input["plans"].get_array().value())
    {
        const String id{plan["id"].get_string().value()};
        SCOPED_TRACE(id);
        tipb::DAGRequest request;
        ASSERT_TRUE(request.ParseFromString(bytes(plan["dag_hex"].value())));
        std::map<Int64, Stored> tables;
        for (auto table : plan["tables"].get_array().value())
            tables.emplace(table["table_id"].get_int64().value(), store(table));
        read(request, tables);
        Object result;
        result.set("id", id);
        for (const bool enabled : {false, true})
        {
            const auto * arm = enabled ? "on" : "off";
            auto ran = run(request, enabled);
            // A request that fails before it runs has no account.
            if (account)
                EXPECT_EQ(account->get(), 0) << arm;
            if (enabled && (!ran->isNull("error") || ran->getArray("warnings")->size() > 0))
                ran->set("response_hex", hexBytes(response(request)));
            result.set(arm, ran);
        }
        result.stringify(output);
        output << '\n';
    }
    output.close();
    ASSERT_TRUE(output.good());
}
} // namespace DB::tests
