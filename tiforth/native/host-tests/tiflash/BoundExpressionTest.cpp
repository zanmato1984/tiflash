#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMyDate.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeMyDuration.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <Debug/MockStorage.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Common/TiFlashException.h>
#include <Flash/Coprocessor/DAGDriver.h>
#include <Flash/Coprocessor/collectOutputFieldTypes.h>
#include <Flash/Statistics/traverseExecutors.h>
#include <Storages/MutableSupport.h>
#include <array>

#include "BoundDiagnostic.h"

#include "../../tiflash-bound/BoundPlan.h"
#include "../../tiflash-bound/NativeBlock.h"
#include "BoundRanges.h"
#include "WireRegion.h"
#include "LocateFixture.h"

namespace DB::tests
{
namespace
{
thread_local TiDB::ColumnInfos * observed_mock_scan_columns = nullptr;
}

void observeBoundMockScanColumns(const TiDB::ColumnInfos & columns)
{
    if (observed_mock_scan_columns)
        *observed_mock_scan_columns = columns;
}

class TiForthBoundExpressionTest : public LocateFixture
{
protected:
    using U64 = Poco::UInt64;

    // A path starts at a projection output or filter condition in the Go plan.
    static void projectPaths(tipb::DAGRequest & request, const tipb::Executor & original, simdjson::dom::element paths)
    {
        auto * projection = request.mutable_executors(1)->mutable_projection();
        projection->clear_exprs();
        request.clear_output_offsets();
        const auto & roots = original.has_projection() ? original.projection().exprs() : original.selection().conditions();
        for (auto path : paths.get_array().value())
        {
            const auto indexes = path.get_array().value();
            const auto slot = indexes.at(0).get_int64().value();
            if (slot < 0 || slot >= roots.size())
                throw std::out_of_range("missing bound expression");
            const auto * node = &roots.Get(slot);
            for (size_t depth = 1; depth < indexes.size(); ++depth)
            {
                const auto child = indexes.at(depth).get_int64().value();
                if (child < 0 || child >= node->children_size())
                    throw std::out_of_range("missing bound argument");
                node = &node->children(child);
            }
            request.add_output_offsets(projection->exprs_size());
            *projection->add_exprs() = *node;
        }
    }

    static tipb::DAGRequest bareScan(const tipb::DAGRequest & bound)
    {
        auto scan = bound;
        while (scan.executors_size() > 1)
            scan.mutable_executors()->RemoveLast();
        scan.clear_output_offsets();
        for (int i = 0; i < scan.executors(0).tbl_scan().columns_size(); ++i)
            scan.add_output_offsets(i);
        return scan;
    }

    static void setDiagnostic(HostResult & entry, const String & message)
    {
        entry.set("message", message);
        if (!simdjson::validate_utf8(message))
            entry.set("message_hex", TiForthBlocks::hexBytes(message));
    }
    static void setWireDiagnostic(HostResult & entry, const tipb::Error & condition)
    {
        const auto & message = TiForthBound::mysqlMessage(condition);
        setDiagnostic(entry, condition.msg());
        if (message != condition.msg())
        {
            entry.set("message_hex", TiForthBlocks::hexBytes(message));
            entry.set("protobuf_message", condition.msg());
        }
    }
    std::map<Int64, std::map<Int64, String>> delta_columns;
    std::map<Int64, std::vector<std::pair<String, String>>> query_ranges;
    std::map<Int64, size_t> stored_counts;

    std::map<Int64, BoundRangeRead> readInputs(const tipb::DAGRequest & request, bool bare) const
    {
        std::map<Int64, BoundRangeRead> result;
        traverseExecutors(&request, [&](const tipb::Executor & node) {
            if (node.has_tbl_scan())
            {
                const auto & scan = node.tbl_scan();
                const auto input = delta_columns.find(scan.table_id());
                if (input != delta_columns.end())
                {
                    auto & read = result[scan.table_id()];
                    for (const auto & column : scan.columns())
                        read.columns.push_back(input->second.at(column.column_id()));
                    if (!bare)
                    {
                        read.ranges = query_ranges.at(scan.table_id());
                        read.descending = scan.desc();
                        read.source_rows = stored_counts.at(scan.table_id());
                    }
                }
            }
            return true;
        });
        return result;
    }
    using TableScans = std::map<Int64, tipb::DAGRequest>;

    TableScans installInputs(tipb::DAGRequest & query, simdjson::dom::element spec, size_t & sequence)
    {
        TableScans scans;
        // The input DAG belongs to this gtest. TiFlash's traversal is read-only
        // and visits both list and tree plans; only the mock table ID is changed.
        traverseExecutors(&query, [&](const tipb::Executor & node) {
            if (!node.has_tbl_scan())
                return true;
            const auto id = node.tbl_scan().table_id();
            if (!scans.contains(id))
            {
                auto table_input = spec;
                if (!spec["tables"].error())
                {
                    bool found = false;
                    for (auto candidate : spec["tables"].get_array().value())
                        if (candidate["table_id"].get_int64().value() == id)
                        {
                            table_input = candidate;
                            found = true;
                            break;
                        }
                    TiForthBlocks::require(found, "missing fixture for bound scan table");
                }
                auto scan = query;
                scan.clear_executors();
                scan.clear_root_executor();
                scan.clear_output_offsets();
                auto * single = scan.add_executors();
                *single = node;
                auto * fields = single->mutable_tbl_scan();
                if (!table_input["table_column_hex"].error())
                {
                    fields->clear_columns();
                    for (auto hex : table_input["table_column_hex"].get_array().value())
                        TiForthBlocks::require(
                            fields->add_columns()->ParseFromString(fromHex(hex.get_string().value())),
                            "invalid input column descriptor");
                }
                for (int i = 0; i < fields->columns_size(); ++i)
                    scan.add_output_offsets(i);
                const auto dm = table_input["delta_merge"];
                const bool use_dm = !dm.error() && dm.get_bool().value();
                context.mockStorage()->setUseDeltaMerge(use_dm);
                const auto table = addBytes("bound_" + std::to_string(++sequence), *fields, table_input, 1, use_dm);
                if (use_dm)
                {
                    stored_counts[table.id] = table_input["rows"].get_array().value().size();
                    auto & declared = delta_columns[table.id];
                    declared[-1] = "_tidb_rowid";
                    for (size_t i = 0; i < table.header.columns(); ++i)
                        declared[fields->columns(i).column_id()] = table.header.getByPosition(i).name;
                    auto & ranges = query_ranges[table.id];
                    for (auto pair : table_input["ranges"].get_array().value())
                        ranges.emplace_back(
                            fromHex(pair.at(0).get_string().value()),
                            fromHex(pair.at(1).get_string().value()));
                }
                fields->set_table_id(table.id);
                scans.emplace(id, std::move(scan));
            }
            // query is mutable, and neither executor order nor child pointers change.
            const_cast<tipb::Executor &>(node).mutable_tbl_scan()->set_table_id(
                scans.at(id).executors(0).tbl_scan().table_id());
            return true;
        });
        return scans;
    }

    // The native fixture holds this table immutable for the lifetime of both
    // local consumers. Read the size of the materialized storage columns, with
    // no extra scan and no reliance on fixture input counts or SQL expectations.
    std::optional<TiForthBound::FullReadWarnings> fullReadWarnings(
        const tipb::DAGRequest & request, const TableScans & scans)
    {
        if (scans.size() != 1)
            return {};
        const auto table_id = scans.begin()->second.executors(0).tbl_scan().table_id();
        auto storage = context.mockStorage();
        if (storage->useDeltaMerge() || !storage->tableExists(table_id))
            return {};
        const auto columns = storage->getColumns(table_id);
        if (columns.empty())
            return {};
        size_t max_binary_column_bytes = 0;
        for (const auto & column : columns)
        {
            if (removeNullable(column.type)->getTypeId() != TypeIndex::String)
                continue;
            // The bridge materializes a constant. Its physical byteSize would
            // not cover the expanded input, so this producer accepts only
            // already-materialized string columns.
            const auto * nullable = typeid_cast<const ColumnNullable *>(column.column.get());
            if (column.column->isColumnConst() || (nullable && nullable->getNestedColumn().isColumnConst()))
                return {};
            max_binary_column_bytes = std::max(max_binary_column_bytes, column.column->byteSize());
        }
        // Each column owns an independent offset buffer. Native byteSize
        // includes the payload plus metadata, so its maximum conservatively
        // covers every subset handed to the Arrow Binary adapter.
        return TiForthBound::FullReadWarnings{
            table_id, columns.front().column->size(), max_binary_column_bytes, getMaxErrorCount(request)};
    }

    HostResult::Ptr copResponse(
        const String & id,
        const tipb::DAGRequest & bound,
        std::optional<TiForthBound::FullReadWarnings> full_read)
    {
        auto query = queryContext(id);
        auto plan = bound;
        BoundRangeRegistration scanned(query, readInputs(plan, false));
        DAGContext dag(plan, query.getCurrentQueryId(), 1);
        TiFlashTestEnv::setUpTestContext(query, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        SCOPE_EXIT({ query.setDAGContext(nullptr); });
        SCOPE_EXIT({ CurrentMemoryTracker::submitLocalDeltaMemory(); });
        TiForthBound::Observation audit;
        TiForthBound::AggregateRegistration aggregations(query, true);
        TiForthBound::Registration session(query, audit, true, full_read);
        tipb::SelectResponse response;
        DAGDriver<DAGRequestKind::Cop> driver(query, plan.start_ts_fallback(), 0, &response);
        driver.execute();
        aggregations.observe(audit);
        HostResult::Ptr out = new HostResult;
        out->set("driver", "DAGDriver<Cop>");
        out->set("execution_mode", dag.getExecutionMode() == ExecutionMode::Pipeline ? "Pipeline" : "unexpected");
        out->set("dag_hex", TiForthBlocks::hexBytes(plan.SerializeAsString()));
        out->set("select_response_hex", TiForthBlocks::hexBytes(response.SerializeAsString()));
        out->set("bind_attempts", U64(audit.submissions));
        out->set("native_calls", U64(audit.native_calls));
        out->set("bp_calls", U64(audit.pipe_calls));
        out->set("warning_budget_stages", U64(audit.warning_budgets.size()));
        out->set("response_bytes", U64(response.ByteSizeLong()));
        out->set("chunks", response.chunks_size());
        out->set("warning_count", Poco::Int64(response.warning_count()));
        HostRows::Ptr warnings = new HostRows;
        for (const auto & warning : response.warnings())
        {
            HostResult::Ptr item = new HostResult;
            item->set("code", warning.code());
            setWireDiagnostic(*item, warning);
            warnings->add(item);
        }
        out->set("warnings", warnings);
        out->set("dag_warning_count", U64(dag.getWarningCount()));
        out->set("error", Poco::Dynamic::Var());
        if (response.has_error())
        {
            HostResult::Ptr error = new HostResult;
            error->set("code", response.error().code());
            setWireDiagnostic(*error, response.error());
            out->set("error", error);
        }
        return out;
    }

    HostResult::Ptr observe(
        const String & id,
        const tipb::DAGRequest & query_plan,
        bool enabled,
        bool bare = false,
        std::optional<TiForthBound::FullReadWarnings> full_read = {})
    {
        auto query = queryContext(id);
        auto plan = query_plan;
        BoundRangeRegistration scanned(query, readInputs(plan, bare));
        DAGContext dag(plan, query.getCurrentQueryId(), 1);
        TiFlashTestEnv::setUpTestContext(query, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        SCOPE_EXIT({ query.setDAGContext(nullptr); });
        SCOPE_EXIT({ CurrentMemoryTracker::submitLocalDeltaMemory(); });
        std::vector<TiForthBound::Observation::Condition> captured_conditions;
        TiForthBound::Observation observed;
        observed.fixture_conditions = &captured_conditions;
        TiForthBound::AggregateRegistration aggregations(query, enabled);
        TiForthBound::Registration session(query, observed, enabled, full_read);
        HostResult::Ptr item = new HostResult, evidence = new HostResult;
        HostRows::Ptr rows = new HostRows, warnings = new HostRows, wires = new HostRows;
        HostRows::Ptr inputs = new HostRows;
        std::mutex input_mutex;
        observed.on_input = [&](const String & node, const Block & block, const Names & names) {
            Block submitted;
            HostRows::Ptr columns = new HostRows, cells = new HostRows;
            for (const auto & name : names)
            {
                submitted.insert(block.getByName(name));
                columns->add(name);
            }
            TiForthBlocks::appendRows(submitted, *cells);
            HostResult::Ptr page = new HostResult;
            page->set("operator", node);
            page->set("columns", columns);
            page->set("rows", cells);
            page->set("bytes", U64(submitted.bytes()));
            std::lock_guard lock(input_mutex);
            inputs->add(page);
        };
        HostRows::Ptr adapted = new HostRows, result_pages = new HostRows, result_bytes = new HostRows;
        evidence->set("adapted_nodes", adapted);
        evidence->set("inputs", inputs);
        if (full_read)
        {
            HostResult::Ptr scope = new HostResult;
            scope->set("source", "sealed_native_mock_storage");
            scope->set("publication", "successful_full_read");
            scope->set("max_rows", U64(full_read->max_rows));
            scope->set("max_binary_column_bytes", U64(full_read->max_binary_column_bytes));
            scope->set("remaining_warning_slots", U64(full_read->remaining_warning_slots));
            scope->set("native_warning_capacity", U64(getMaxErrorCount(plan)));
            if (plan.has_max_warning_count())
                scope->set("request_warning_capacity", U64(plan.max_warning_count()));
            evidence->set("full_read_warnings", scope);
        }
        item->set("rows", rows);
        item->set("result_page_rows", result_pages);
        item->set("result_page_bytes", result_bytes);
        item->set("dag_hex", TiForthBlocks::hexBytes(plan.SerializeAsString()));
        HostRows::Ptr result_declarations = new HostRows;
        const auto declared = collectOutputFieldTypes(plan);
        for (const auto offset : plan.output_offsets())
        {
            const auto & field = declared.at(offset);
            HostResult::Ptr entry = new HostResult;
            entry->set("type", field.tp());
            entry->set("flags", U64(field.flag()));
            entry->set("width", field.flen());
            entry->set("decimal", field.decimal());
            entry->set("charset", field.charset());
            entry->set("collation_id", field.collate());
            entry->set("field_type_hex", TiForthBlocks::hexBytes(field.SerializeAsString()));
            result_declarations->add(entry);
        }
        item->set("declared_fields", result_declarations);
        item->set("flags", Poco::UInt64(plan.flags()));
        item->set("sql_mode", Poco::UInt64(plan.sql_mode()));
        bool executor_ready = false, published = false;
        try
        {
            auto executor = queryExecute(query, false);
            if (!dynamic_cast<PipelineExecutor *>(executor.get()))
                throw std::logic_error("expected PipelineExecutor");
            executor_ready = true;
            HostRows::Ptr fields = new HostRows;
            for (const auto & f : executor->getSampleBlock())
            {
                HostResult::Ptr desc = new HostResult;
                desc->set("name", f.name);
                desc->set("name_hex", TiForthBlocks::hexBytes(f.name));
                desc->set("type", f.type->getName());
                desc->set("nullable", f.type->isNullable());
                fields->add(desc);
            }
            item->set("fields", fields);
            auto result = executor->execute([&](const Block & b) {
                result_pages->add(U64(b.rows()));
                result_bytes->add(U64(b.bytes()));
                TiForthBlocks::appendRows(b, *rows);
            });
            result.verify();
            item->set("error", Poco::Dynamic::Var());
            published = true;
        }
        catch (const std::exception & e)
        {
            aggregations.observe(observed);
            HostResult::Ptr error = new HostResult;
            if (!observed.failure.origin.empty())
            {
                const auto & failure = observed.failure;
                error->set("code", int(failure.code));
                error->set("sqlstate", failure.state);
                setDiagnostic(*error, failure.message);
                if (failure.origin == "tiforth_function" || failure.origin == "tiforth_operator")
                    evidence->set("core_rejection", error);
                item->set("error_origin", failure.origin);
            }
            else if (const auto * flash = dynamic_cast<const TiFlashException *>(&e))
            {
                error->set("code", flash->getError().standardName());
                setDiagnostic(*error, flash->displayText());
                item->set("error_origin", "tiflash");
            }
            else if (const auto * db = dynamic_cast<const DB::Exception *>(&e))
            {
                error->set("code", db->code());
                setDiagnostic(*error, db->displayText());
                item->set("error_origin", "tiflash");
            }
            else
            {
                setDiagnostic(*error, String(e.what()));
                item->set("error_origin", "tiflash");
            }
            item->set("error", error);
            if (!executor_ready)
                item->set("fields", Poco::Dynamic::Var());
        }
        aggregations.observe(observed);
        std::vector<tipb::Error> recorded;
        dag.consumeWarnings(recorded);
        for (const auto & warning : recorded)
        {
            HostResult::Ptr w = new HostResult;
            w->set("code", warning.code());
            setWireDiagnostic(*w, warning);
            warnings->add(w);
        }
        HostRows::Ptr evaluation = new HostRows, visible_conditions = new HostRows;
        for (const auto & condition : captured_conditions)
        {
            HostResult::Ptr entry = new HostResult;
            entry->set("level", condition.warning ? "Warning" : "Error");
            entry->set("code", int(condition.code));
            entry->set("sqlstate", condition.state);
            setDiagnostic(*entry, condition.message);
            evaluation->add(entry);
        }
        size_t cursor = 0;
        for (const auto & warning : recorded)
        {
            HostResult::Ptr entry = new HostResult;
            entry->set("level", "Warning");
            entry->set("code", warning.code());
            setWireDiagnostic(*entry, warning);
            while (cursor < captured_conditions.size() && !captured_conditions[cursor].warning)
                ++cursor;
            if (cursor < captured_conditions.size() && warning.code() == captured_conditions[cursor].code
                && TiForthBound::mysqlMessage(warning) == captured_conditions[cursor].message)
                entry->set("sqlstate", captured_conditions[cursor++].state);
            else
                entry->set("sqlstate", Poco::Dynamic::Var{}); // native tipb::Error carries no SQLSTATE
            visible_conditions->add(entry);
        }
        item->set("evaluation_conditions", evaluation);
        item->set("conditions", visible_conditions);
        item->set("condition_scope", "DAGContext::consumeWarnings");
        item->set("warnings", warnings);
        item->set("warning_count", U64(dag.getWarningCount()));
        item->set("warning_capacity", U64(getMaxErrorCount(plan)));
        if (full_read)
        {
            // Keep the callback's raw input/result/diagnostic evidence above,
            // including failures. The local owner returns its completed result
            // separately and releases a pending result on error.
            HostResult::Ptr delivered = new HostResult;
            delivered->set("completed", published);
            delivered->set("error", item->get("error"));
            if (published)
            {
                delivered->set("rows", rows);
                delivered->set("conditions", visible_conditions);
                delivered->set("warning_count", U64(dag.getWarningCount()));
            }
            item->set("published_full_read", delivered);
        }
        item->set("executor", executor_ready ? Poco::Dynamic::Var("PipelineExecutor") : Poco::Dynamic::Var{});
        item->set("execution_mode", dag.getExecutionMode() == ExecutionMode::Pipeline ? "Pipeline" : "unexpected");
        for (const auto & submitted : observed.plans)
            wires->add(TiForthBlocks::hexBytes(submitted));
        bool catalog_declined = false;
        traverseExecutors(&plan, [&](const tipb::Executor & node) {
            if (node.has_projection() || node.has_selection() || node.has_aggregation())
            {
                HostResult::Ptr physical = new HostResult;
                physical->set("executor_id", node.executor_id());
                physical->set("operator", tipb::ExecType_Name(node.tp()));
                const auto stage = observed.stages[node.executor_id()];
                physical->set("bind_attempts", U64(stage.submissions));
                physical->set("fragments", U64(stage.opens));
                physical->set("native_calls", U64(stage.native));
                if (!stage.catalog_decline.empty())
                {
                    physical->set("catalog_decline", stage.catalog_decline);
                    physical->set("decline_source", stage.decline_source);
                    catalog_declined = true;
                }
                if (auto budget = observed.warning_budgets.find(node.executor_id()); budget != observed.warning_budgets.end())
                {
                    HostResult::Ptr scope = new HostResult;
                    scope->set("slots", U64(budget->second.slots));
                    scope->set("max_rows", U64(budget->second.max_rows));
                    physical->set("warning_budget", scope);
                }
                adapted->add(physical);
            }
            return true;
        });
        evidence->set("bound_plans", wires);
        evidence->set("bind_attempts", U64(observed.submissions));
        evidence->set("native_calls", U64(observed.native_calls));
        evidence->set("fragments", U64(observed.started));
        evidence->set("bp_calls", U64(observed.pipe_calls));
        evidence->set("source_rows", U64(observed.source_rows));
        evidence->set("eof", U64(observed.eof));
        evidence->set("result_rows", U64(observed.result_rows));
        evidence->set("grants", U64(observed.memory->grants));
        evidence->set("releases", U64(observed.memory->releases));
        const auto route = evidence->has("core_rejection") ? "tiforth_unsupported"
            : catalog_declined                             ? "tiforth_declined"
            : observed.started                             ? "tiforth"
            : observed.submissions                         ? "adapter_error"
            : executor_ready                               ? "native"
                                                           : "native_planner_rejected";
        if (!scanned.tables.empty())
        {
            HostRows::Ptr storage = new HostRows;
            for (const auto & [table, read] : scanned.tables)
            {
                HostResult::Ptr src = new HostResult;
                HostRows::Ptr columns = new HostRows, ranges = new HostRows;
                for (const auto & col : read.columns)
                    columns->add(col);
                for (const auto & [lo, hi] : read.ranges)
                {
                    HostRows::Ptr bounds = new HostRows;
                    bounds->add(TiForthBlocks::hexBytes(lo));
                    bounds->add(TiForthBlocks::hexBytes(hi));
                    ranges->add(bounds);
                }
                src->set("table", Poco::Int64(table));
                src->set("columns", columns);
                src->set("original_ranges", ranges);
                HostRows::Ptr actual = new HostRows;
                for (const auto & [lo, hi] : read.effective_ranges)
                {
                    HostRows::Ptr pair = new HostRows;
                    pair->add(TiForthBlocks::hexBytes(lo));
                    pair->add(TiForthBlocks::hexBytes(hi));
                    actual->add(pair);
                }
                src->set("ranges", actual);
                src->set("mvcc_setups", U64(read.mvcc_setups));
                src->set("descending", read.descending);
                if (read.descending)
                    src->set("ordering", "PhysicalTopN(_tidb_rowid DESC)");
                storage->add(src);
            }
            item->set("delta_merge_reads", storage);
        }
        item->set("route", route);
        item->set("route_evidence", evidence);
        return item;
    }
    void originalStoragePlans(bool exercise_full_read);
};

void TiForthBoundExpressionTest::originalStoragePlans(bool exercise_full_read)
{
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    size_t index = 0;
    for (auto entry : fixture.get_object().value())
    {
        const String id(entry.key);
        const auto s = entry.value;
        SCOPED_TRACE(id);
        tipb::DAGRequest bound;
        ASSERT_TRUE(bound.ParseFromString(fromHex(s["dag_hex"].get_string().value())));
        const auto scans = installInputs(bound, s, index);
        ASSERT_FALSE(scans.empty());
        const auto & scan = scans.begin()->second;
        const auto stage = s["stage"].get_string().value();
        auto request = bound;
        if (stage == "scan")
            request = scan;
        else if (stage == "project" || stage == "filter")
        {
            request = bareScan(bound);
            auto * out = request.add_executors();
            out->set_tp(tipb::TypeProjection);
            out->set_executor_id("project");
            projectPaths(request, bound.executors(1), s["paths"]);
        }
        HostResult modes;
        modes.set("sql_case", String(s["sql_case"].get_string().value()));
        modes.set("stage", String(stage));
        if (!s["origin"].error())
            modes.set("origin", String(s["origin"].get_string().value()));
        if (!s["plan_path"].error())
        {
            HostRows::Ptr path = new HostRows;
            for (auto index : s["plan_path"].get_array().value())
                path->add(Poco::Int64(index.get_int64().value()));
            modes.set("plan_path", path);
        }
        if (!s["parent_demand"].error())
        {
            HostResult::Ptr demand = new HostResult;
            HostRows::Ptr calls = new HostRows;
            for (auto count : s["parent_demand"]["required_rows"].get_array().value())
                calls->add(U64(count.get_uint64().value()));
            demand->set("required_rows", calls);
            if (!s["parent_demand"]["limit"].error())
            {
                HostResult::Ptr limit = new HostResult;
                limit->set("offset", U64(s["parent_demand"]["limit"]["offset"].get_uint64().value()));
                limit->set("count", U64(s["parent_demand"]["limit"]["count"].get_uint64().value()));
                demand->set("limit", limit);
            }
            modes.set("parent_demand", demand);
        }
        const auto full_read = exercise_full_read ? fullReadWarnings(request, scans) : std::nullopt;
        for (bool enabled : {false, true})
        {
            auto label = id + (enabled ? "_on" : "_off");
            HostResult::Ptr readbacks = new HostResult;
            for (const auto & [table_id, table_scan] : scans)
                readbacks->set(
                    std::to_string(table_id),
                    observe(label + "_table_" + std::to_string(table_id), table_scan, enabled, true));
            auto result = observe(label, request, enabled, false, full_read);
            if (enabled && (result->getValue<String>("route") == "tiforth_unsupported"
                            || result->getArray("evaluation_conditions")->size()))
                result->set("cop_response", copResponse(label + "_cop", request, full_read));
            if (!s["parent_demand"]["limit"].error())
            {
                const auto demand = s["parent_demand"]["limit"];
                const UInt64 offset = demand["offset"].get_uint64().value();
                const UInt64 count = demand["count"].get_uint64().value();
                auto limited = request;
                ASSERT_TRUE(limited.has_root_executor());
                auto * child = limited.release_root_executor();
                auto * root = limited.mutable_root_executor();
                root->set_tp(tipb::TypeLimit);
                root->set_executor_id("parent_read_demand");
                auto * limit = root->mutable_limit();
                limit->set_limit(offset + count);
                limit->set_allocated_child(child);
                auto prefix = observe(label + "_parent_demand", limited, enabled);
                prefix->set("offset", U64(offset));
                prefix->set("count", U64(count));
                result->set("demanded", prefix);
            }
            result->set("bare_scans", readbacks);
            if (scans.size() == 1)
                result->set("bare_scan", readbacks->get(std::to_string(scans.begin()->first)));
            modes.set(enabled ? "on" : "off", result);
        }
        report(id, modes);
    }
}
TEST_F(TiForthBoundExpressionTest, DecodedProtocolNumbersPrecedeUnknownVarints)
{
    using TiForthBound::declineCause;
    using TiForthBound::unknownExprId;
    tipb::Expr absent;
    EXPECT_FALSE(unknownExprId(absent));
    tipb::Expr missing;
    missing.mutable_unknown_fields()->AddVarint(tipb::Expr::kTpFieldNumber, static_cast<UInt64>(-7));
    missing.mutable_unknown_fields()->AddVarint(tipb::Expr::kSigFieldNumber, static_cast<UInt64>(-9));
    const auto bytes = missing.SerializeAsString();
    tipb::Expr decoded;
    ASSERT_TRUE(decoded.ParseFromString(bytes));
    ASSERT_FALSE(decoded.has_tp());
    ASSERT_FALSE(decoded.has_sig());
    const auto tp = unknownExprId(decoded);
    ASSERT_TRUE(tp);
    EXPECT_EQ(declineCause(tp->source, std::to_string(tp->raw)), "unknown_expr_type:-7");

    tipb::Expr known;
    known.set_tp(tipb::ScalarFunc);
    ASSERT_TRUE(decoded.ParseFromString(known.SerializeAsString() + bytes));
    ASSERT_TRUE(decoded.has_tp());
    ASSERT_FALSE(decoded.has_sig());
    const auto sig = unknownExprId(decoded);
    ASSERT_TRUE(sig);
    EXPECT_EQ(declineCause(sig->source, std::to_string(sig->raw)), "unknown_scalar:-9");

    for (const auto value : {tipb::Unspecified, tipb::MultiplyReal, tipb::LocalMatchAgainstBoolean})
    {
        known.set_sig(value);
        const auto wire = known.SerializeAsString();
        for (const auto & mixed : {bytes + wire, wire + bytes})
        {
            ASSERT_TRUE(decoded.ParseFromString(mixed));
            ASSERT_TRUE(decoded.has_sig());
            EXPECT_EQ(decoded.sig(), value);
            EXPECT_FALSE(unknownExprId(decoded));
        }
    }
    known.clear_sig();
    known.set_tp(tipb::Null);
    ASSERT_TRUE(decoded.ParseFromString(bytes + known.SerializeAsString()));
    EXPECT_TRUE(decoded.has_tp());
    EXPECT_FALSE(unknownExprId(decoded));
    EXPECT_FALSE(decoded.ParseFromString(String(1, '\x08')));
}

TEST_F(TiForthBoundExpressionTest, RejectMismatchedNativeArrayInput)
{
    const BoundFlashType scalar{TiDB::TypeLongLong, 0, 20, 0, 63, 0};
    const BoundFlashType vector{TiDB::TypeTiDBVectorFloat32, 0, 3, 0, 63, 0};
    const auto plain = std::make_shared<DataTypeInt64>();
    const auto floats = std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>());
    const auto integers = std::make_shared<DataTypeArray>(plain);
    // Every column that the expressions read is checked. The others stay with
    // the host, whatever they hold.
    const NamesAndTypes vector_input{{"x", plain}, {"neighbor", floats}};
    const NamesAndTypes integer_array_neighbor{{"x", plain}, {"neighbor", integers}};
    EXPECT_TRUE(TiForthBound::resolveInputFields(vector_input, {scalar, vector}, {}, std::array<size_t, 2>{0, 1}).has_value());
    EXPECT_FALSE(TiForthBound::resolveInputFields(integer_array_neighbor, {scalar, vector}, {}, std::array<size_t, 2>{0, 1}).has_value());
    EXPECT_EQ(
        TiForthBound::resolveInputFields(integer_array_neighbor, {scalar, vector}, {}, std::array<size_t, 1>{0})
            ->size(),
        1);
    auto ordinary_array = vector;
    ordinary_array.array = 1;
    EXPECT_FALSE(TiForthBound::resolveInputFields(vector_input, {scalar, ordinary_array}, {}, std::array<size_t, 2>{0, 1}).has_value());
    EXPECT_FALSE(TiForthBound::resolveInputFields(vector_input, {scalar, scalar}, {}, std::array<size_t, 2>{0, 1}).has_value());
}

TEST_F(TiForthBoundExpressionTest, ValidateNativeInputCarriersBeforeBinding)
{
    const BoundFlashType float_field{TiDB::TypeFloat, 0, 12, 0, 63, 0};
    const BoundFlashType double_field{TiDB::TypeDouble, 0, 22, 0, 63, 0};
    const BoundFlashType new_date{TiDB::TypeNewDate, 0, 10, 0, 63, 0};
    const BoundFlashType small_int{TiDB::TypeShort, 0, 5, 0, 63, 0};
    auto ref = [](tipb::Projection & project, size_t slot, int tp) {
        WriteBufferFromOwnString value;
        encodeDAGInt64(slot, value);
        auto * expression = project.add_exprs();
        expression->set_tp(tipb::ColumnRef);
        expression->set_val(value.str());
        expression->mutable_field_type()->set_tp(tp);
    };
    using TiForthBound::resolveInputFields;

    const NamesAndTypes scan{{"f", std::make_shared<DataTypeFloat32>()},
        {"k", std::make_shared<DataTypeInt64>()}, {"d", std::make_shared<DataTypeMyDate>()}};
    tipb::Projection projection;
    ref(projection, 0, TiDB::TypeFloat);
    ref(projection, 1, TiDB::TypeLongLong);
    ref(projection, 2, TiDB::TypeDate);
    const auto admitted = resolveInputFields(scan, {float_field, small_int, new_date}, projection.exprs(), std::array<size_t, 3>{0, 1, 2});
    ASSERT_TRUE(admitted.has_value());
    EXPECT_EQ((*admitted)[1].tp, TiDB::TypeShort);
    EXPECT_EQ((*admitted)[1].width, 5);
    EXPECT_EQ((*admitted)[2].tp, TiDB::TypeDate);
    EXPECT_FALSE(resolveInputFields(scan, {double_field, small_int, new_date}, projection.exprs(), std::array<size_t, 3>{0, 1, 2}).has_value());
    projection.mutable_exprs(0)->mutable_field_type()->set_tp(TiDB::TypeDouble);
    EXPECT_FALSE(resolveInputFields(scan, {float_field, small_int, new_date}, projection.exprs(), std::array<size_t, 3>{0, 1, 2}).has_value());
    projection.mutable_exprs(0)->mutable_field_type()->set_tp(TiDB::TypeFloat);
    ref(projection, 0, TiDB::TypeLongLong);
    EXPECT_FALSE(resolveInputFields(scan, {float_field, small_int, new_date}, projection.exprs(), std::array<size_t, 3>{0, 1, 2}).has_value());

    // A scan that states no collation takes the one of the reference. Two that
    // differ contradict each other.
    const NamesAndTypes text{{"s", std::make_shared<DataTypeString>()}};
    const auto described = [](int32_t collate) { return BoundFlashType{TiDB::TypeString, 0, -1, -1, collate, 0}; };
    tipb::Projection text_projection;
    ref(text_projection, 0, TiDB::TypeString);
    text_projection.mutable_exprs(0)->mutable_field_type()->set_collate(-46);
    const auto taken = resolveInputFields(text, {described(0)}, text_projection.exprs(), std::array<size_t, 1>{0});
    ASSERT_TRUE(taken.has_value());
    EXPECT_EQ((*taken)[0].collate, -46);
    EXPECT_FALSE(resolveInputFields(text, {described(-45)}, text_projection.exprs(), std::array<size_t, 1>{0}).has_value());

    const NamesAndTypes computed{{"acos", makeNullable(std::make_shared<DataTypeFloat64>())}};
    tipb::Projection computed_projection;
    ref(computed_projection, 0, TiDB::TypeDouble);
    const auto computed_fields = resolveInputFields(computed, {std::nullopt}, computed_projection.exprs(), std::array<size_t, 1>{0});
    ASSERT_TRUE(computed_fields.has_value());
    EXPECT_EQ((*computed_fields)[0].tp, TiDB::TypeDouble);
    EXPECT_FALSE(resolveInputFields(computed, {float_field}, {}, std::array<size_t, 1>{0}).has_value());

    // CAST(a AS DOUBLE) and a: Go gives the first reference DECIMAL(48, 30).
    const BoundFlashType decimal_field{TiDB::TypeNewDecimal, TiDB::ColumnFlagNotNull, 10, 2, 63, 0};
    const NamesAndTypes decimals{{"a", std::make_shared<DataTypeDecimal<Decimal64>>(10, 2)}};
    tipb::Projection casts;
    ref(casts, 0, TiDB::TypeNewDecimal);
    casts.mutable_exprs(0)->mutable_field_type()->set_flen(48);
    casts.mutable_exprs(0)->mutable_field_type()->set_decimal(30);
    ref(casts, 0, TiDB::TypeNewDecimal);
    casts.mutable_exprs(1)->mutable_field_type()->set_flen(10);
    casts.mutable_exprs(1)->mutable_field_type()->set_decimal(2);
    for (const auto & scanned : {std::optional<BoundFlashType>{decimal_field}, std::optional<BoundFlashType>{}})
    {
        const auto fields = resolveInputFields(decimals, {scanned}, casts.exprs(), std::array<size_t, 1>{0});
        ASSERT_TRUE(fields.has_value());
        EXPECT_EQ((*fields)[0].width, 10);
        EXPECT_EQ((*fields)[0].decimal, 2);
    }
    casts.mutable_exprs(0)->mutable_field_type()->set_tp(TiDB::TypeDouble);
    EXPECT_FALSE(resolveInputFields(decimals, {decimal_field}, casts.exprs(), std::array<size_t, 1>{0}).has_value());
}

TEST_F(TiForthBoundExpressionTest, NativeInputLayoutsSeparatePhysicalCarriers)
{
    using TiForthBound::resolveInputFields;
    const BoundFlashType signed_int{TiDB::TypeShort, TiDB::ColumnFlagNotNull, 5, 0, 63, 0};
    const BoundFlashType unsigned_int{TiDB::TypeLongLong, TiDB::ColumnFlagUnsigned, 20, 0, 63, 0};
    const BoundFlashType floating{TiDB::TypeFloat, 0, 12, -1, 63, 0};
    const BoundFlashType double_width{TiDB::TypeDouble, 0, 22, -1, 63, 0};
    const BoundFlashType bytes{TiDB::TypeVarString, 0, 64, -1, 63, 0};
    const BoundFlashType date{TiDB::TypeDate, 0, 10, 0, 63, 0};
    const BoundFlashType datetime{TiDB::TypeDatetime, 0, 26, 6, 63, 0};
    const BoundFlashType duration{TiDB::TypeTime, 0, 17, 6, 63, 0};
    const BoundFlashType decimal{TiDB::TypeNewDecimal, 0, 10, 2, 63, 0};
    const BoundFlashType json{TiDB::TypeJSON, 0, -1, 0, 63, 0};
    const BoundFlashType year{TiDB::TypeYear, TiDB::ColumnFlagUnsigned, 4, 0, 63, 0};
    const BoundFlashType enumeration{TiDB::TypeEnum, 0, 1, 0, -46, 0};
    const BoundFlashType null{TiDB::TypeNull, 0, 0, 0, 63, 0};

    using TiForthBound::IntegerHandoff;
    const BoundFlashType int_width{TiDB::TypeLong, 0, 11, 0, 63, 0};
    struct LayoutCase
    {
        const char * name;
        DataTypePtr carrier;
        BoundFlashType admitted;
        BoundFlashType refused;
        IntegerHandoff handoff = IntegerHandoff::NotInteger;
    };
    // Admission compares integer signedness only. A carrier of the declared
    // width is borrowed; one of another width (Int64 declared SMALLINT, UInt8
    // declared BIGINT UNSIGNED) stays admitted and converts at the handoff.
    const std::vector<LayoutCase> cases{
        {"signed width", makeNullable(std::make_shared<DataTypeInt64>()), signed_int, unsigned_int,
            IntegerHandoff::Converted},
        {"unsigned width", std::make_shared<DataTypeUInt8>(), unsigned_int, signed_int, IntegerHandoff::Converted},
        {"declared width", std::make_shared<DataTypeInt32>(), int_width, unsigned_int, IntegerHandoff::Borrowed},
        {"Float32", std::make_shared<DataTypeFloat32>(), floating, double_width},
        {"Float64", std::make_shared<DataTypeFloat64>(), double_width, floating},
        {"bytes", std::make_shared<DataTypeString>(), bytes, signed_int},
        {"date", std::make_shared<DataTypeMyDate>(), date, datetime},
        {"datetime", std::make_shared<DataTypeMyDateTime>(6), datetime, duration},
        {"duration", std::make_shared<DataTypeMyDuration>(6), duration, signed_int},
        {"unsupported declaration", std::make_shared<DataTypeString>(), bytes, decimal},
        // Only the plan tells a JSON from a String and a YEAR from a SMALLINT.
        {"json", std::make_shared<DataTypeString>(), json, signed_int},
        {"year", makeNullable(std::make_shared<DataTypeInt16>()), year, unsigned_int, IntegerHandoff::Borrowed},
        {"unsigned year", std::make_shared<DataTypeUInt16>(), year, signed_int, IntegerHandoff::Borrowed},
        {"enum", std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values{{"x", 1}}), enumeration, bytes,
            IntegerHandoff::Borrowed},
        {"null", makeNullable(std::make_shared<DataTypeNothing>()), null, signed_int},
    };
    for (const auto & test : cases)
    {
        SCOPED_TRACE(test.name);
        const NamesAndTypes input{{"value", test.carrier}};
        const auto fields = resolveInputFields(input, {test.admitted}, {}, std::array<size_t, 1>{0});
        ASSERT_TRUE(fields.has_value());
        EXPECT_EQ(fields->at(0).tp, test.admitted.tp);
        EXPECT_EQ(fields->at(0).flags, test.admitted.flags
            & ~(test.carrier->isNullable() ? TiDB::ColumnFlagNotNull : 0));
        EXPECT_EQ(TiForthBound::integerHandoff(test.carrier, fields->at(0)), test.handoff);
        EXPECT_FALSE(resolveInputFields(input, {test.refused}, {}, std::array<size_t, 1>{0}).has_value());
    }

    const NamesAndTypes datetime_input{{"value", std::make_shared<DataTypeMyDateTime>(6)}};
    const NamesAndTypes duration_input{{"value", std::make_shared<DataTypeMyDuration>(6)}};
    for (const int fsp : {-2, 7})
    {
        auto invalid_datetime = datetime;
        invalid_datetime.decimal = fsp;
        EXPECT_FALSE(resolveInputFields(datetime_input, {invalid_datetime}, {}, std::array<size_t, 1>{0}).has_value());
        auto invalid_duration = duration;
        invalid_duration.decimal = fsp;
        EXPECT_FALSE(resolveInputFields(duration_input, {invalid_duration}, {}, std::array<size_t, 1>{0}).has_value());
    }
}

TEST_F(TiForthBoundExpressionTest, NativePageBorrowsIntegerCarriersAtTheirWidth)
{
    auto tiny = ColumnInt8::create();
    auto unsigned_int = ColumnUInt32::create();
    auto ordinals = ColumnInt16::create();
    auto small = ColumnInt16::create();
    auto small_nulls = ColumnUInt8::create();
    for (const Int8 v : {0, -1, 127, -128})
        tiny->getData().push_back(v);
    for (const UInt32 v : {0U, 1U, 4294967295U, 7U})
        unsigned_int->getData().push_back(v);
    // TiFlash's DataTypeEnum16 words of the ENUM ordinals 0, 32767, 32768 and 65535.
    for (const Int16 v : {0, 32767, -32768, -1})
        ordinals->getData().push_back(v);
    for (const Int16 v : {5, 0, -5, 300})
        small->getData().push_back(v);
    for (const UInt8 v : {0, 1, 0, 0})
        small_nulls->getData().push_back(v);
    const auto enum_type = std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values{{"zero", 0}});
    Block block;
    block.insert({std::move(tiny), std::make_shared<DataTypeInt8>(), "tiny"});
    block.insert({std::move(unsigned_int), std::make_shared<DataTypeUInt32>(), "unsigned_int"});
    block.insert({std::move(ordinals), enum_type, "ordinal"});
    block.insert({ColumnNullable::create(std::move(small), std::move(small_nulls)),
        makeNullable(std::make_shared<DataTypeInt16>()), "small"});

    auto page = std::make_unique<TiForthBound::NativePage>();
    page->block = block;
    const auto described = page->describe({"tiny", "unsigned_int", "ordinal", "small"});
    ASSERT_EQ(described.width, 4);
    ASSERT_EQ(described.rows, 4);
    const auto data = [&](const String & name) -> const void * {
        const auto & column = *block.getByName(name).column;
        const auto * nullable = typeid_cast<const ColumnNullable *>(&column);
        const auto & values = nullable ? nullable->getNestedColumn() : column;
        return values.getRawData().data;
    };
    // Every column is the Block's own buffer at its native width.
    const std::vector<std::pair<String, uint32_t>> carriers{
        {"tiny", BoundFlashInt8}, {"unsigned_int", BoundFlashUInt32}, {"ordinal", BoundFlashEnum16}, {"small", BoundFlashInt16}};
    for (size_t i = 0; i < carriers.size(); ++i)
    {
        SCOPED_TRACE(carriers[i].first);
        EXPECT_EQ(described.columns[i].values, data(carriers[i].first));
        EXPECT_EQ(described.columns[i].integer, carriers[i].second);
    }
    EXPECT_EQ(described.columns[3].nulls,
        typeid_cast<const ColumnNullable &>(*block.getByName("small").column).getNullMapData().data());
    for (const auto & converted : page->legacy)
        EXPECT_TRUE(converted.bytes.empty() && converted.offsets.empty());
    // The bridge reads the borrowed Enum16 words as TiForth's UInt16 ordinal.
    const auto * ordinal = static_cast<const UInt16 *>(described.columns[2].values);
    EXPECT_EQ(std::vector<UInt16>(ordinal, ordinal + 4), (std::vector<UInt16>{0, 32767, 32768, 65535}));
}

TEST_F(TiForthBoundExpressionTest, IntegerResultsWriteBackInBulk)
{
    // A nullable SMALLINT result (kind 7) with row 2 NULL.
    const Int16 small[] = {1, -2, 32767, 4};
    const uint8_t validity[] = {0b1011};
    const BoundFlashOutput narrow{7, small, nullptr, validity, 0, 0};
    auto nullable = makeNullable(std::make_shared<DataTypeInt16>())->createColumn();
    ASSERT_TRUE(TiForthBound::appendIntegers(narrow, *nullable, 4));
    const auto & column = typeid_cast<const ColumnNullable &>(*nullable);
    const auto & values = typeid_cast<const ColumnInt16 &>(column.getNestedColumn()).getData();
    EXPECT_EQ(std::vector<Int16>(values.begin(), values.end()), (std::vector<Int16>{1, -2, 0, 4}));
    const auto & nulls = column.getNullMapData();
    EXPECT_EQ(std::vector<UInt8>(nulls.begin(), nulls.end()), (std::vector<UInt8>{0, 0, 1, 0}));

    // A filter keeps the native input column: an Int64 carrier declared
    // SMALLINT receives its Int16 survivors. A second page appends.
    auto wide = ColumnInt64::create();
    ASSERT_TRUE(TiForthBound::appendIntegers(narrow, *wide, 4));
    ASSERT_TRUE(TiForthBound::appendIntegers({7, small, nullptr, nullptr, 0, 0}, *wide, 2));
    EXPECT_EQ(std::vector<Int64>(wide->getData().begin(), wide->getData().end()),
        (std::vector<Int64>{1, -2, 0, 4, 1, -2}));

    // Every narrow kind names its native word.
    const UInt8 tiny_unsigned[] = {255};
    const UInt32 int_unsigned[] = {4294967295U};
    auto tiny_column = ColumnUInt8::create();
    ASSERT_TRUE(TiForthBound::appendIntegers({9, tiny_unsigned, nullptr, nullptr, 0, 0}, *tiny_column, 1));
    EXPECT_EQ(tiny_column->getData()[0], 255);
    auto int_column = ColumnUInt32::create();
    ASSERT_TRUE(TiForthBound::appendIntegers({11, int_unsigned, nullptr, nullptr, 0, 0}, *int_column, 1));
    EXPECT_EQ(int_column->getData()[0], 4294967295U);

    // Other kinds and non-integer destinations are no integer results.
    const Float64 real[] = {1.5};
    EXPECT_FALSE(TiForthBound::appendIntegers({3, real, nullptr, nullptr, 0, 0}, *int_column, 1));
    auto float_column = ColumnFloat64::create();
    EXPECT_FALSE(TiForthBound::appendIntegers(narrow, *float_column, 4));
}

TEST_F(TiForthBoundExpressionTest, ResultsOfOtherKindsWriteBack)
{
    // Three rows, the second NULL, whose bits start at 1.
    const uint8_t validity[] = {0b1010};
    const auto append = [&](const DataTypePtr & nested, BoundFlashOutput output) {
        const auto type = makeNullable(nested);
        auto column = type->createColumn();
        output.validity = validity;
        output.valid_offset = 1;
        TiForthBound::appendResult(output, type, *column, 3);
        const auto & nullable = typeid_cast<const ColumnNullable &>(*column);
        const auto & nulls = nullable.getNullMapData();
        EXPECT_EQ(std::vector<UInt8>(nulls.begin(), nulls.end()), (std::vector<UInt8>{0, 1, 0}));
        return column;
    };
    const auto at = [](const IColumn & column, size_t row) { return column[row]; };

    const Float32 real[] = {1.5, 2.5, -3.5};
    const auto wide = append(std::make_shared<DataTypeFloat64>(), {12, real, nullptr, nullptr, 0, 0});
    EXPECT_EQ(at(*wide, 0), Field(Float64(1.5)));
    EXPECT_EQ(at(*wide, 2), Field(Float64(-3.5)));

    const uint8_t bits[] = {0b1000};
    const auto booleans = append(std::make_shared<DataTypeUInt8>(), {2, bits, nullptr, nullptr, 1, 0});
    EXPECT_EQ(at(*booleans, 0), Field(UInt64(0)));
    EXPECT_EQ(at(*booleans, 2), Field(UInt64(1)));

    const int32_t offsets[] = {1, 3, 4, 4};
    const auto strings = append(std::make_shared<DataTypeString>(), {4, "xabc", offsets, nullptr, 0, 0});
    EXPECT_EQ(at(*strings, 0), Field(String("ab")));
    EXPECT_EQ(at(*strings, 2), Field(String()));

    const Float32 elements[] = {9, 1, 2, 3};
    const auto vectors = append(
        std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>()),
        {15, elements, offsets, nullptr, 0, 0});
    EXPECT_EQ(at(*vectors, 0), Field(Array{Field(Float64(1)), Field(Float64(2))}));
    EXPECT_EQ(at(*vectors, 2), Field(Array{}));

    const auto null = makeNullable(std::make_shared<DataTypeNothing>());
    auto nothing = null->createColumn();
    TiForthBound::appendResult({16, nullptr, nullptr, nullptr, 0, 0}, null, *nothing, 2);
    ASSERT_EQ(nothing->size(), 2);
    EXPECT_TRUE(nothing->isNullAt(1));

    auto text = ColumnString::create();
    EXPECT_THROW(
        TiForthBound::appendResult({3, real, nullptr, nullptr, 0, 0}, std::make_shared<DataTypeString>(), *text, 1),
        std::logic_error);
}

TEST_F(TiForthBoundExpressionTest, DeltaMergeScanWithoutRegisteredRangesKeepsHandleId)
{
    const String db = "bound";
    const String table = "unregistered_ranges";
    const String handle = MutSup::extra_handle_column_name;
    const MockColumnInfoVec schema{
        {handle, TiDB::TypeLongLong, false},
        {"value", TiDB::TypeLongLong, false},
    };
    auto makeColumn = [](Int64 value) {
        auto column = ColumnInt64::create();
        column->getData().push_back(value);
        return column;
    };
    Block input;
    input.insert({makeColumn(21), std::make_shared<DataTypeInt64>(), handle});
    input.insert({makeColumn(42), std::make_shared<DataTypeInt64>(), "value"});
    auto storage = context.mockStorage();
    storage->setUseDeltaMerge(true);
    context.addMockDeltaMerge({db, table}, schema, input.getColumnsWithTypeAndName(), 1);
    const auto id = storage->getTableInfoForDeltaMerge(db + "." + table).id;
    auto plan = context.scan(db, table, true).build(context);
    auto query = queryContext("bound_scan_without_registered_ranges");
    DAGContext dag(*plan, query.getCurrentQueryId(), 1);
    TiFlashTestEnv::setUpTestContext(query, &dag, storage, TestType::EXECUTOR_TEST);
    SCOPE_EXIT({ query.setDAGContext(nullptr); });

    // Intentionally use the real native read without a BoundRangeRegistration.
    TiDB::ColumnInfos columns;
    observed_mock_scan_columns = &columns;
    SCOPE_EXIT({ observed_mock_scan_columns = nullptr; });
    auto stream = storage->getStreamFromDeltaMerge(query, id);
    ASSERT_TRUE(stream);
    ASSERT_EQ(columns.size(), 2);
    EXPECT_EQ(columns[0].name, handle);
    EXPECT_EQ(columns[0].id, MutSup::extra_handle_id);
    EXPECT_EQ(columns[1].name, "value");
    EXPECT_EQ(columns[1].id, 1);
}

TEST_F(TiForthBoundExpressionTest, OriginalStoragePlans)
{
    originalStoragePlans(false);
}

TEST_F(TiForthBoundExpressionTest, FullReadWarningPilot)
{
    originalStoragePlans(true);
}

class TiForthWireRecordTest : public TiForthBoundExpressionTest
{
protected:
    HostResult::Ptr runRegion(const WireRegionInput & input, const String & id, UInt64 & sequence)
    {
        tipb::DAGRequest original;
        TiForthBlocks::require(original.ParseFromString(input.dag) && original.executors_size() == 2
                               && original.executors(0).has_tbl_scan() && original.executors(1).has_selection(),
                               "expected the original scan and selection");
        HostResult::Ptr entry = new HostResult;
        entry->set("input", input.describe(id));
        for (bool enabled : {false, true})
        {
            const auto & scan = original.executors(0).tbl_scan();
            auto read = readWireRegion(input, scan, ++sequence, *context.context);
            HostResult::Ptr arm = new HostResult;
            arm->set("enabled", enabled);
            arm->set("ingress", read.audit);
            arm->set("pipeline", Poco::Dynamic::Var());
            arm->set("error", Poco::Dynamic::Var());
            if (read.decoded)
            {
                const String label = "wire_region_" + std::to_string(sequence);
                context.mockStorage()->addTableBlock(read.table, read.decoded);
                auto bare = observe(label + "_scan", bareScan(original), enabled, true);
                auto result = observe(label, original, enabled);
                HostRows::Ptr decoded = new HostRows;
                TiForthBlocks::appendRows(read.decoded, *decoded);
                read.audit->set("decoded_rows", decoded);
                arm->set("bare_scan", bare);
                arm->set("pipeline", result);
                arm->set("route", result->get("route"));
                arm->set("error", result->get("error"));
            }
            else
            {
                const auto attempts = read.audit->getArray("attempts");
                const auto final = attempts->getObject(attempts->size() - 1);
                if (final->getValue<String>("outcome") == "exception")
                    arm->set("error", final);
                arm->set("route", "native_ingress_rejected");
            }
            entry->set(enabled ? "on" : "off", arm);
        }
        return entry;
    }
};

TEST_F(TiForthWireRecordTest, RegionIngressAndPipeline)
{
    simdjson::dom::parser parser;
    auto cases = parser.load(inputPath()).value();
    UInt64 sequence = 100;
    for (auto item : cases.get_object().value())
    {
        const String id(item.key);
        SCOPED_TRACE(id);
        const auto spec = item.value;
        const auto span = spec["range"].get_array().value();
        WireRegionInput input{fromHex(spec["dag_hex"].get_string().value()),
                              {fromHex(span.at(0).get_string().value()), fromHex(span.at(1).get_string().value())}, {}};
        auto records = [&](const char * source) {
            input.records.clear();
            for (auto row : spec[source].get_array().value())
                input.records.emplace_back(fromHex(row["key_hex"].get_string().value()),
                                           fromHex(row["value_hex"].get_string().value()));
        };
        records("records");
        auto result = runRegion(input, id, sequence);
        records("committed_records");
        result->set("committed_region", runRegion(input, id, sequence));
        report(id, *result);
    }
}
} // namespace DB::tests
