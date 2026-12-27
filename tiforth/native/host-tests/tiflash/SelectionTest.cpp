#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Executor/PipelineExecutorContext.h>
#include <TiDB/Schema/TiDB.h>

#include "HostTest.h"
#include "../../selection/tiflash-pipeline/State.h"

#include <algorithm>
#include <google/protobuf/text_format.h>

namespace DB::tests
{
class TiForthSelectionTest : public TiForthHostTest
{
protected:
    Block addTable(const String & name, simdjson::dom::element spec, size_t concurrency = 1)
    {
        Block header;
        MockColumnInfoVec schema;
        for (auto item : spec["columns"].get_array().value())
        {
            String column(item["name"].get_string().value());
            const bool nullable = item["nullable"].get_bool().value();
            const bool is_unsigned = item["sql_type"].get_string().value() == "bigint unsigned";
            DataTypePtr type = is_unsigned ? DataTypePtr(std::make_shared<DataTypeUInt64>())
                                           : std::make_shared<DataTypeInt64>();
            if (nullable)
                type = makeNullable(type);
            header.insert({type->createColumn(), type, column});
            schema.push_back({column, TiDB::TP::TypeLongLong, nullable});
        }
        auto columns = header.cloneEmptyColumns();
        for (auto row : spec["rows"].get_array().value())
        {
            size_t index = 0;
            for (auto cell : row.get_array().value())
            {
                if (cell.is_null())
                    columns.at(index)->insertDefault();
                else if (removeNullable(header.getByPosition(index).type)->getTypeId() == TypeIndex::UInt64)
                    columns.at(index)->insert(cell.get_uint64().value());
                else
                    columns.at(index)->insert(cell.get_int64().value());
                ++index;
            }
            if (index != columns.size())
                throw std::logic_error("selection fixture width differs from MockStorage");
        }
        context.addMockTable(
            "tiforth", name, schema, header.cloneWithColumns(std::move(columns)).getColumnsWithTypeAndName(), concurrency);
        return header;
    }
};

TEST_F(TiForthSelectionTest, ExistingFiltersAndCompositions)
{
    using namespace TiForthSelectionPipeline;
    simdjson::dom::parser parser;
    auto fixture = parser.load(inputPath()).value();
    // The shared integer DAGs have no collation. ExecutorTest's usual builder
    // defaults to UTF8MB4_BIN, which would change the bound predicate.
    context.setCollation(0);
    // The explicit cases also record which predicates the existing adapter admits.
    // SQL optimizer pushdown and MySQL cursor behavior do not enter this executor fixture.
    const std::map<String, bool> inventory{
        {"where_00", true}, {"where_01", true}, {"where_10", true}, {"where_11", true},
        {"where_00_changed", true}, {"where_01_changed", true}, {"where_10_changed", true},
        {"where_11_changed", true}, {"where_all_unknown_changed", true},
        {"where_star", true}, {"where_remap", true}, {"where_gt", false},
        {"where_star_nullable", true}, {"where_remap_nullable", true},
        {"where_nested_local", true}, {"where_nested_unsupported", false},
        {"ordered_filtered_integers", true}, {"ordered_surviving_integers", true},
        {"where_all_unknown", true}, {"where_unsigned", false},
        {"where_computed_parent", true}, {"where_partial_pushdown", false},
        {"where_composed_local", true}, {"where_composed_rejected", true}, {"where_composed_empty", true},
        {"where_nested_workers", true}, {"where_00_workers", true}, {"where_00_mock_workers", false}, {"where_composed_parallel", false},
        {"where_composed_conjunction", false}, {"where_composed_partial", false}, {"where_composed_unsupported_filter", false},
    };
    std::map<String, Block> tables;
    for (const auto & [name, expects_tiforth] : inventory)
    {
        SCOPED_TRACE(name);
        const bool historical_source = name == "where_00_workers";
        const bool worker_filter = historical_source || name == "where_nested_workers" || name == "where_00_mock_workers";
        const bool parallel = worker_filter || name == "where_composed_parallel";
        const size_t concurrency = parallel ? 2 : 1;
        String source_case = name;
        if (name == "where_nested_workers")
            source_case = "where_nested_local";
        else if (historical_source || name == "where_00_mock_workers")
            source_case = "where_00";
        auto spec = fixture["cases"][source_case].value();
        String table(spec["table"].get_string().value());
        auto native_name = table;
        if (parallel)
            native_name += "_parallel";
        std::replace(native_name.begin(), native_name.end(), '.', '_');
        if (!tables.contains(native_name))
            tables.emplace(native_name, addTable(native_name, fixture["tables"][table].value(), concurrency));

        const bool composed = name.starts_with("where_composed_");
        const bool ordered_control = name.starts_with("ordered_");
        const bool nullable_payload = name == "where_star_nullable" || name == "where_remap_nullable";
        ASTPtr predicate = lt(col("a"), col(nullable_payload ? "id" : "b"));
        if (name == "where_gt" || name == "where_composed_unsupported_filter")
            predicate = gt(col("a"), col("b"));
        else if (ordered_control || name == "where_nested_local" || name == "where_nested_workers")
            predicate = And(predicate, lt(col("c"), col("d")));
        else if (name == "where_nested_unsupported")
            predicate = And(predicate, gt(col("c"), col("d")));
        else if (name == "where_composed_conjunction")
            predicate = And(predicate, lt(col("v"), col("b")));
        else if (name == "where_partial_pushdown")
            predicate = And(predicate, Not_eq(col("id"), lit(Field(Int64{839}))));
        else if (name == "where_composed_partial")
            predicate = And(predicate, Not_eq(col("id"), lit(Field(Int64{867}))));

        MockAstVec outputs{col("id")};
        if (name == "where_star" || name == "where_star_nullable")
            outputs = {col("b"), col("id"), col("a")};
        else if (name == "where_remap" || name == "where_remap_nullable")
            outputs = {col("b"), col("id"), col("b")};
        else if (name == "where_computed_parent")
            outputs = {plusInt(col("id"), lit(Field(Int64{1})))};
        else if (composed)
            outputs = {col("id"), lt(col("v"), col("b")), col("v"), col("id"), lt(col("b"), col("v"))};
        auto scan = context.scan("tiforth", native_name, true);
        // MockColumnInfo cannot express unsigned integer types. Use the actual
        // fixture header before building either scan fields or ColumnRefs.
        const auto & header = tables.at(native_name);
        for (auto & [_, column] : scan.getRoot()->output_schema)
            if (removeNullable(header.getByPosition(column.id).type)->isUnsignedInteger())
                column.setUnsignedFlag();
        auto request = scan.filter(predicate).project(outputs).build(context);

        if (historical_source)
        {
            request->Clear();
            const auto text = String(fixture["two_worker_request"].get_string().value());
            ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(text, request.get()));
            ASSERT_EQ(request->ShortDebugString(), text);
        }

        HostResult::Ptr bound_input = new HostResult;
        HostRows::Ptr declared_names = new HostRows, declared_columns = new HostRows;
        size_t input_slot = 0;
        for (const auto & field : tables.at(native_name))
        {
            tipb::ColumnInfo column;
            column.set_column_id(input_slot++);
            column.set_tp(TiDB::TypeLongLong);
            column.set_columnlen(20);
            column.set_flag((field.type->isNullable() ? 0 : TiDB::ColumnFlagNotNull)
                | (removeNullable(field.type)->isUnsignedInteger() ? TiDB::ColumnFlagUnsigned : 0));
            declared_names->add(field.name);
            declared_columns->add(TiForthBlocks::hexBytes(column.SerializeAsString()));
        }
        bound_input->set("columns", declared_names);
        // The archived source supplies its own complete one-based declarations
        // inside the request. ExecutorTest's generated tables use its zero-based IDs.
        if (!historical_source)
            bound_input->set("table_column_hex", declared_columns);
        bound_input->set("dag_hex", TiForthBlocks::hexBytes(request->SerializeAsString()));
        HostResult modes;
        modes.set("bound_fixture", bound_input);
        for (bool enabled : {false, true})
        {
            // The separate scheduler fixture measures the filter-only resource
            // contract. The mandatory complete DAG runner evaluates other shapes.
            if (enabled && !expects_tiforth)
                continue;
            auto query = queryContext(name + (enabled ? "_on" : "_off"));
            auto input = fixture["tables"][table]["rows"].get_array().value();
            TiForthSelectionPipeline::Run run(query, enabled, true, tables.at(native_name), input);
            ParallelProbe probe;
            const auto caller = TiForthSelectionPipeline::threadId();
            // Preserve the two original source layouts while the native mock
            // scan owns the input columns and the scheduler owns both tasks.
            if (historical_source || name == "where_00_mock_workers")
                probe.first_partition_rows = 96;
            else if (name == "where_nested_workers")
                probe.first_partition_rows = 32;
            run.parallel = parallel ? &probe : nullptr;
            run.mock_storage = !historical_source;
            Registration registration(run);
            HostRows::Ptr payload_pages = new HostRows;
            auto result = runPipeline(query, *request, [&](const Block & page) {
                if (!nullable_payload)
                    return;
                const auto & first = page.getByPosition(0).column;
                const auto & last = page.getByPosition(2).column;
                size_t nulls = 0;
                for (size_t i = 0; i < page.rows(); ++i)
                    nulls += first->isNullAt(i);
                HostResult::Ptr observed = new HostResult;
                observed->set("rows", U64(page.rows()));
                observed->set("first_column_nulls", U64(nulls));
                observed->set("shares_first_and_last", first.get() == last.get());
                payload_pages->add(observed);
            }, {}, nullptr, concurrency);
            if (nullable_payload)
                result->set("payload_pages", payload_pages);
            const auto & audit = *run.audit;
            size_t inputs = audit.bp.inputs, finishes = audit.bp.finishes;
            if (parallel)
                for (const auto & worker : probe.workers)
                {
                    inputs += worker.bp.inputs;
                    finishes += worker.bp.finishes;
                }
            const auto bp_calls = inputs + finishes;
            const bool delegated = bp_calls > 0;
            EXPECT_EQ(delegated, enabled && expects_tiforth) << run.reason;
            EXPECT_EQ(audit.grants.load(), audit.releases.load());
            EXPECT_EQ(historical_source ? probe.eof.load() : run.eof, concurrency);
            size_t native_calls = 0, projection_calls = 0;
            for (const auto & event : *run.events)
            {
                const auto call = event.extract<HostResult::Ptr>();
                if (call->getValue<String>("action") == "prefix")
                {
                    native_calls += call->getValue<String>("op") == "FilterTransformOp";
                    projection_calls += call->getValue<String>("op") == "ExpressionTransformOp";
                }
            }
            EXPECT_EQ(native_calls, delegated ? 0 : concurrency);
            if (parallel && delegated)
            {
                const auto & [first, second] = probe.workers;
                EXPECT_GT(first.bp.inputs, 0);
                EXPECT_GT(second.bp.inputs, 0);
                EXPECT_EQ(first.bp_eof, 1);
                EXPECT_EQ(second.bp_eof, 1);
                EXPECT_EQ(first.group, second.group);
                EXPECT_EQ(first.plan, second.plan);
                EXPECT_NE(first.task, second.task);
                EXPECT_NE(first.binding.executed_operator, 0);
                EXPECT_EQ(first.binding.executed_operator, second.binding.executed_operator);
                EXPECT_EQ(audit.bridge_releases.load(), 1);
            }

            HostResult::Ptr evidence = new HostResult;
            evidence->set("bp_calls", U64(bp_calls));
            evidence->set("native_calls", U64(native_calls));
            evidence->set("native_projection_calls", U64(projection_calls));
            evidence->set("binding", run.reason);
            evidence->set("bp_finishes", U64(finishes));
            if (ordered_control)
                evidence->set("source_eof", U64(run.eof));
            evidence->set("workers", U64(concurrency));
            if (parallel && delegated)
            {
                const auto & [first, second] = probe.workers;
                evidence->set("shared_binding", first.group == second.group && first.plan == second.plan
                    && first.binding.executed_operator == second.binding.executed_operator);
                evidence->set("distinct_tasks", first.task != second.task);
            }
            if (worker_filter)
            {
                HostRows::Ptr partitions = new HostRows;
                for (const auto & worker : probe.workers)
                {
                    HostResult::Ptr part = new HostResult;
                    part->set("rows", worker.rows);
                    part->set("source_blocks", U64(worker.blocks));
                    part->set("source_eof", U64(worker.source_eof));
                    part->set("bp_inputs", U64(worker.bp.inputs));
                    part->set("bp_finishes", U64(worker.bp.finishes));
                    part->set("bp_continuations", U64(worker.bp.continuations));
                    part->set("bp_has_more", U64(worker.bp.has_more));
                    part->set("bp_even", U64(worker.bp.even));
                    part->set("bp_needs_more", U64(worker.bp.needs_more));
                    part->set("bp_sink_pages", U64(worker.bp.sink_pages));
                    part->set("survivor_ranges", worker.ranges);
                    part->set("pipeline_compiles", U64(worker.binding.pipelines));
                    part->set("selection_binds", U64(worker.binding.operators));
                    part->set("function_binds", U64(worker.binding.functions));
                    part->set("input_releases", U64(worker.releases));
                    partitions->add(part);
                }
                const auto & [first, second] = probe.workers;
                const bool native_readers = !first.reader_thread.empty() && !second.reader_thread.empty()
                    && first.reader_thread != second.reader_thread && first.reader_thread != caller && second.reader_thread != caller;
                EXPECT_TRUE(native_readers);
                evidence->set("distinct_native_readers", native_readers);
                HostRows::Ptr functions = new HostRows;
                for (size_t i = 0; i < (name == "where_nested_workers" ? 2u : 1u); ++i)
                {
                    const auto first_function = first.binding.executed_comparisons[i];
                    const auto second_function = second.binding.executed_comparisons[i];
                    EXPECT_EQ(first_function, second_function);
                    EXPECT_EQ(first_function != 0, delegated);
                    functions->add(first_function != 0 && first_function == second_function);
                }
                if (delegated && name == "where_nested_workers")
                    EXPECT_NE(first.binding.executed_comparisons[0], first.binding.executed_comparisons[1]);
                evidence->set("shared_executed_comparisons", functions);
                evidence->set("partitions", partitions);
                evidence->set("group_binds", U64(run.group_binds));
                evidence->set("bridge_releases", U64(audit.bridge_releases.load()));
                ASSERT_GT(run.pages->size(), 0);
                auto first_page = run.pages->getObject(0);
                evidence->set("source_eof_at_first_offer", first_page->getValue<U64>("source_eof"));
            }
            evidence->set("input_releases", U64(audit.input_releases.load()));
            evidence->set("grants", U64(audit.grants.load()));
            evidence->set("releases", U64(audit.releases.load()));
            result->set("route", delegated ? "tiforth" : "native");
            result->set("route_evidence", evidence);
            if (run.finalized_filter)
                result->set("finalized_filter", run.finalized_filter);
            if (historical_source)
            {
                HostRows::Ptr source = new HostRows;
                for (const auto & worker : probe.workers)
                    for (const auto & row : *worker.rows)
                        source->add(row);
                result->set("scan_rows", source);
                result->set("request", request->ShortDebugString());
                result->set("source", "SignedRowsSourceOp");
            }
            else
            {
                result->set("scan_rows", run.source_rows);
                if (worker_filter)
                    result->set("source", "MockTableScanBlockInputStream");
            }
            modes.set(enabled ? "on" : "off", result);
        }
        if (ordered_control)
            report("controls/" + name, modes);
        else
            report(composed ? "composition/" + name.substr(15) : "selection/" + name, modes);
    }
}

TEST_F(TiForthSelectionTest, StopAfterOneDelivery)
{
    using namespace TiForthSelectionPipeline;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    context.setCollation(0);
    const auto header = addTable("stop_rows", fixture["tables"]["where_00.t"].value());
    auto request = context.scan("tiforth", "stop_rows", true).filter(lt(col("a"), col("b"))).project({"id"}).build(context);
    for (bool fail : {false, true})
    {
        const String name = fail ? "error_after_page" : "cancel_after_page";
        HostResult modes;
        for (bool enabled : {false, true})
        {
            auto query = queryContext(name + (enabled ? "_on" : "_off"));
            TiForthSelectionPipeline::Run run(query, enabled, true, header, {});
            run.mock_storage = true;
            StopGate gate;
            run.stop_gate = &gate;
            Registration registration(run);

            Block retained;
            size_t inputs_live_at_stop = 0, bridge_releases_at_stop = 0;
            bool cancelled = false;
            std::exception_ptr error;
            const auto injected = std::make_exception_ptr(std::runtime_error("native result consumer failed"));
            auto result = runPipeline(query, *request, [&](const Block & page) {
                EXPECT_FALSE(retained);
                retained = page;
                inputs_live_at_stop = run.audit->bp.inputs - run.audit->input_releases.load();
                bridge_releases_at_stop = run.audit->bridge_releases.load();
                if (fail)
                    run.exec->onErrorOccurred(injected);
                else
                    run.exec->cancel();
                cancelled = run.exec->isCancelled();
                gate.signal();
            }, [&](std::exception_ptr observed) { error = observed; });

            // The native executor has closed. Retain the first host page long enough to read it again.
            ASSERT_TRUE(retained);
            EXPECT_TRUE(cancelled);
            EXPECT_EQ(error, fail ? injected : std::exception_ptr{});
            EXPECT_EQ(run.eof, 0);
            const auto & audit = *run.audit;
            EXPECT_EQ(audit.bp.finishes, 0);
            EXPECT_EQ(audit.bp.continuations, 0);
            EXPECT_EQ(audit.bp.has_more, size_t(enabled));
            EXPECT_EQ(inputs_live_at_stop, size_t(enabled));
            EXPECT_EQ(bridge_releases_at_stop, 0);
            EXPECT_EQ(audit.bridge_releases.load(), size_t(enabled));
            EXPECT_EQ(audit.bp.inputs, enabled ? run.blocks : 0);
            EXPECT_EQ(audit.grants.load(), audit.releases.load());
            EXPECT_EQ(audit.input_releases.load(), audit.bp.inputs);
            const auto bp_calls = audit.bp.inputs + audit.bp.continuations;
            EXPECT_EQ(bp_calls > 0, enabled);
            size_t native_calls = 0;
            for (const auto & event : *run.events)
            {
                const auto call = event.extract<HostResult::Ptr>();
                native_calls += call->getValue<String>("op") == "FilterTransformOp"
                    && call->getValue<String>("action") == "prefix";
            }
            EXPECT_EQ(native_calls > 0, !enabled);
            HostRows::Ptr after_close = new HostRows;
            TiForthBlocks::appendRows(retained, *after_close);
            HostResult::Ptr evidence = new HostResult;
            evidence->set("bp_calls", U64(bp_calls));
            evidence->set("native_calls", U64(native_calls));
            evidence->set("grants", U64(audit.grants.load()));
            evidence->set("releases", U64(audit.releases.load()));
            evidence->set("input_releases", U64(audit.input_releases.load()));
            result->set("route", bp_calls > 0 ? "tiforth" : "native");
            result->set("route_evidence", evidence);
            result->set("rows_after_close", after_close);
            result->set("fields_after_close", TiForthSelectionPipeline::fields(retained));
            result->set("scan_rows_before_stop", run.source_rows);
            result->set("source_blocks", U64(run.blocks));
            result->set("source_eof", U64(run.eof));
            result->set("inputs_live_at_stop", U64(inputs_live_at_stop));
            result->set("bridge_releases_at_stop", U64(bridge_releases_at_stop));
            result->set("bridge_releases", U64(audit.bridge_releases.load()));
            result->set("bp_has_more", U64(audit.bp.has_more));
            result->set("bp_continuations", U64(audit.bp.continuations));
            result->set("bp_finishes", U64(audit.bp.finishes));
            result->set("cancelled", cancelled);
            if (error)
                result->set("error", "native result consumer failed");
            modes.set(enabled ? "on" : "off", result);
        }
        report("selection/" + name, modes);
    }
}
}
