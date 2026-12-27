#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Common/TiFlashException.h>
#include <DataStreams/MockTableScanBlockInputStream.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <Operators/BlockInputStreamSourceOp.h>

#include <algorithm>

#include "LocateFixture.h"
#include "LocateHostPage.h"
#include "../../locate/tiflash-bp/LocateControl.h"
#include "../../projection/tiflash-pipeline/State.h"

namespace DB::tests
{
namespace
{
const ColumnNullable & physicalNullable(const IColumn & column)
{
    const auto * constant = typeid_cast<const ColumnConst *>(&column);
    return typeid_cast<const ColumnNullable &>(constant ? constant->getDataColumn() : column);
}

HostResult::Ptr pageField(const Block & block, const ColumnWithTypeAndName & field)
{
    HostResult::Ptr entry = new HostResult;
    const auto & carrier = *field.column;
    const auto & nullable = physicalNullable(carrier);
    String null_map;
    for (const auto value : nullable.getNullMapData())
        null_map.push_back(value ? '1' : '0');
    entry->set("rows", Poco::UInt64(block.rows()));
    entry->set("physical_rows", Poco::UInt64(nullable.size()));
    entry->set("storage", carrier.getName());
    entry->set("null_map", null_map);
    return entry;
}
}

void observeLocateInput(const BlockInputStreamSourceOp & source, const IBlockInputStream & reader, Block & block)
{
    auto * control = TiForthProjectionPipeline::locateQueryObservation();
    if (!control)
        return;
    if (!control->workers.empty())
    {
        const auto id = reinterpret_cast<uintptr_t>(&source);
        auto worker = std::find_if(control->workers.begin(), control->workers.end(),
                                   [&](const auto & candidate) { return candidate.source_id == id; });
        TiForthBlocks::require(worker != control->workers.end(), "unexpected native LOCATE source");
        TiForthBlocks::require(dynamic_cast<const MockTableScanBlockInputStream *>(&reader), "expected a MockStorage reader");
        const auto reader_id = reinterpret_cast<uintptr_t>(&reader);
        TiForthBlocks::require(!worker->reader_id || worker->reader_id == reader_id, "native LOCATE reader changed");
        worker->reader_id = reader_id;
        if (worker->reader_thread.empty())
            worker->reader_thread = TiForthProjectionPipeline::threadId();
        if (block)
        {
            ++worker->reader_pages;
            TiForthBlocks::appendRows(block, *worker->input);
        }
        else
            ++worker->reader_eof;
    }
    if (!control->mock_source_pages || !block)
        return;
    auto & field = block.getByName("h");
    if (control->constant_mock_haystack)
    {
        const auto first = (*field.column)[0];
        for (size_t row = 1; row < block.rows(); ++row)
            if ((*field.column)[row] != first)
                throw std::logic_error("constant LOCATE page contains different source values");
        field.column = field.type->createColumnConst(block.rows(), first);
    }
    control->mock_source_pages->add(pageField(block, field));
    control->mock_input_null_maps.push_back(physicalNullable(*field.column).getNullMapColumnPtr());
}

class TiForthLocateTest : public LocateFixture
{
public:
    static void SetUpTestCase()
    {
        LocateFixture::SetUpTestCase();
        // Existing experimental native baseline for the dual-arity benchmark.
        // The stock TiFlash revision rejects Locate3Args during DAG planning.
        registerBinaryLocateFrom();
    }
};

TEST_F(TiForthLocateTest, LiteralAndDualArity)
{
    using namespace TiForthProjectionPipeline;
    simdjson::dom::parser parser;
    const auto fixture = parser.load(inputPath()).value();
    for (auto item : fixture["cases"].get_object().value())
    {
        String name(item.key);
        if (name == "binary_boundaries_workers")
            continue;
        SCOPED_TRACE(name);
        const auto spec = item.value;
        auto request = readRequest(spec["wire_path"]).second;
        ASSERT_EQ(request.executors_size(), 2);
        if (name == "binary_nonliteral" || name == "binary_charset")
        {
            auto * arg = request.mutable_executors(1)->mutable_projection()->mutable_exprs(0)->mutable_children(0);
            if (name == "binary_nonliteral")
            {
                const auto & haystack = request.executors(1).projection().exprs(0).children(1);
                *arg = haystack;
                WriteBufferFromOwnString encoded;
                encodeDAGInt64(0, encoded);
                arg->set_val(encoded.releaseStr());
            }
            else
                arg->mutable_field_type()->set_charset("utf8mb4");
        }
        const bool eligible = spec["selected"].get_bool().value();
        const bool denial_case = name == "binary_refusal";
        const auto page_control = spec["page_control"];
        auto * scan = request.mutable_executors(0)->mutable_tbl_scan();
        const auto table = addBytes(name, *scan, spec);
        scan->set_table_id(table.id);
        HostResult modes;
        if (!eligible)
            modes.set("bound_dag", TiForthBlocks::hexBytes(request.SerializeAsString()));
        for (bool enabled : {false, true})
        {
            if (enabled && !eligible)
                continue; // The complete DAG fixture submits all overloads to TiForth.
            auto query = queryContext(name + (enabled ? "_on" : "_off"));
            TiForthProjectionPipeline::Run run(query, table, enabled, true);
            Registration registration(run);
            LocateRefusal refusal;
            LocateQueryControl control(enabled && denial_case ? &refusal : nullptr);
            Block retained;
            HostRows::Ptr result_pages = new HostRows;
            Columns output_null_maps;
            if (!page_control.error())
            {
                const auto page_size = page_control["block_rows"].get_uint64().value();
                query.setSetting("max_block_size", Field(UInt64(page_size)));
                control.constant_mock_haystack = page_control["constant"].get_bool().value();
                control.mock_source_pages = new HostRows;
            }
            observeLocateQuery(&control);
            SCOPE_EXIT({ observeLocateQuery(nullptr); });
            String diagnostic;
            auto result = runPipeline(query, request, [&](const Block & page) {
                if (control.mock_source_pages)
                {
                    const auto & field = page.getByPosition(0);
                    result_pages->add(pageField(page, field));
                    output_null_maps.push_back(physicalNullable(*field.column).getNullMapColumnPtr());
                    if (!retained)
                        retained = page;
                }
            }, [&](std::exception_ptr exception) {
                try
                {
                    std::rethrow_exception(exception);
                }
                catch (const TiFlashException & error)
                {
                    if (!error.getError().is(Errors::Coprocessor::MemoryLimitExceeded))
                        throw;
                    EXPECT_EQ(exception, refusal.original);
                    diagnostic = error.displayText();
                }
            }, nullptr, 1, {}, true);
            const auto & audit = *run.audit;
            const auto bp_calls = audit.bp.pipe_calls + audit.source_eof + refusal.attempts;
            const bool delegated = bp_calls > 0;
            const bool dual = request.output_offsets_size() == 2;
            const bool denied = enabled && denial_case;
            EXPECT_EQ(delegated, enabled && eligible);
            EXPECT_EQ(!diagnostic.empty(), denied);
            EXPECT_EQ(audit.grants.load(), audit.releases.load());
            EXPECT_EQ(audit.source_eof, delegated && !denied ? 1 : 0);
            if (denied)
            {
                EXPECT_EQ(refusal.attempts, 2);
                EXPECT_GT(audit.grants.load(), 0);
                result->set("error", diagnostic);
                result->set("error_code", "FLASH:Coprocessor:MemoryLimitExceeded");
            }
            if (dual && enabled)
            {
                EXPECT_EQ(control.dual_bindings, 1);
                EXPECT_GT(control.overload_calls[0], 0);
                EXPECT_EQ(control.overload_calls[0], control.overload_calls[1]);
            }
            size_t native_calls = 0;
            for (const auto & event : *run.events)
            {
                const auto call = event.extract<HostResult::Ptr>();
                native_calls += call->getValue<String>("op") == "ExpressionTransformOp"
                    && call->getValue<String>("action") == "prefix";
            }
            EXPECT_EQ(native_calls > 0, !delegated);
            HostResult::Ptr evidence = new HostResult;
            evidence->set("binding", audit.routing);
            evidence->set("bp_calls", U64(bp_calls));
            evidence->set("pipe_calls", U64(audit.bp.pipe_calls));
            evidence->set("allocation_attempts", U64(refusal.attempts));
            evidence->set("native_calls", U64(native_calls));
            evidence->set("bp_eof", U64(audit.source_eof));
            evidence->set("grants", U64(audit.grants.load()));
            evidence->set("releases", U64(audit.releases.load()));
            HostRows::Ptr grants = new HostRows;
            for (const auto bytes : control.grant_charges)
                grants->add(U64(bytes));
            EXPECT_EQ(grants->size(), audit.grants.load());
            evidence->set("grant_bytes", grants);
            evidence->set("locate_two_arg_calls", U64(control.overload_calls[0]));
            evidence->set("locate_three_arg_calls", U64(control.overload_calls[1]));
            result->set("route", delegated ? "tiforth" : "native");
            result->set("scan_rows", run.source_rows);
            result->set("route_evidence", evidence);
            if (control.mock_source_pages)
            {
                HostRows::Ptr first = new HostRows;
                if (retained)
                    TiForthBlocks::appendRows(retained, *first);
                ASSERT_EQ(control.mock_input_null_maps.size(), output_null_maps.size());
                for (size_t i = 0; i < output_null_maps.size(); ++i)
                {
                    // Retain both column owners until comparison so the
                    // allocator cannot reuse a freed address as false evidence.
                    const auto & source = typeid_cast<const ColumnUInt8 &>(*control.mock_input_null_maps[i]);
                    const auto & destination = typeid_cast<const ColumnUInt8 &>(*output_null_maps[i]);
                    result_pages->getObject(i)->set("shares_input_null_map",
                                                    source.getData().data() == destination.getData().data());
                }
                result->set("physical_source_pages", control.mock_source_pages);
                result->set("physical_result_pages", result_pages);
                result->set("first_page_after_close", first);
            }
            if (dual)
                result->set("native_extension", "experimental binary Locate3Args planning");
            modes.set(enabled ? "on" : "off", result);
        }
        report("locate/" + name, modes);
    }
}

TEST_F(TiForthLocateTest, SharedBindingAcrossMockStorageWorkers)
{
    using namespace TiForthProjectionPipeline;
    simdjson::dom::parser parser;
    const auto spec = parser.load(inputPath()).value()["cases"]["binary_boundaries_workers"].value();
    auto [wire, request] = readRequest(spec["wire_path"]);
    auto * scan = request.mutable_executors(0)->mutable_tbl_scan();
    constexpr size_t worker_count = 2;
    const auto table = addBytes("dual_workers", *scan, spec, worker_count);
    scan->set_table_id(table.id);
    HostResult modes;
    for (bool enabled : {false, true})
    {
        auto query = queryContext(enabled ? "dual_workers_on" : "dual_workers_off");
        query.setSetting("max_block_size", Field(UInt64{2}));
        TiForthProjectionPipeline::Run run(query, table, enabled, true);
        Registration registration(run);
        LocateQueryControl control(nullptr);
        control.workers.resize(worker_count);
        run.observe_source = [&](size_t task, const SourceOp & source) {
            control.workers.at(task).source_id = reinterpret_cast<uintptr_t>(&source);
        };
        observeLocateQuery(&control);
        SCOPE_EXIT({ observeLocateQuery(nullptr); });
        const auto caller = threadId();
        size_t result_pages = 0;
        auto result = runPipeline(query, request, [&](const Block &) { ++result_pages; }, {}, nullptr, worker_count, {}, true);

        HostRows::Ptr workers = new HostRows;
        size_t bp_eof = 0, pipe_calls = 0, native_calls = 0, native_readers = 0;
        for (const auto & event : *run.events)
        {
            const auto item = event.extract<HostResult::Ptr>();
            native_calls += item->getValue<String>("op") == "ExpressionTransformOp"
                && item->getValue<String>("action") == "prefix";
        }
        for (const auto & worker : control.workers)
        {
            const auto & audit = *worker.audit;
            const auto & evaluation = worker.evaluation;
            HostResult::Ptr item = new HostResult;
            item->set("input", worker.input);
            item->set("evaluation_input", worker.evaluation_input);
            item->set("projection", worker.output);
            item->set("reader_id", U64(worker.reader_id));
            item->set("reader_thread", worker.reader_thread);
            item->set("reader_pages", U64(worker.reader_pages));
            item->set("reader_eof", U64(worker.reader_eof));
            item->set("host_projection", U64(worker.host_projection));
            item->set("bound_projection", U64(evaluation.bound_projection));
            item->set("bp_task", U64(evaluation.task_state));
            item->set("pipe_calls", U64(audit.bp.pipe_calls));
            item->set("sink_pages", U64(audit.bp.sink_pages));
            item->set("bp_eof", U64(audit.source_eof));
            item->set("input_releases", U64(audit.input_releases.load()));
            item->set("bridge_releases", U64(audit.bridge_releases.load()));
            item->set("grants", U64(audit.grants.load()));
            item->set("releases", U64(audit.releases.load()));
            item->set("refunded_bytes", U64(worker.refunded_bytes));
            HostRows::Ptr calls = new HostRows;
            HostRows::Ptr overload_calls = new HostRows;
            HostRows::Ptr charges = new HostRows;
            for (size_t i = 0; i < 2; ++i)
            {
                calls->add(U64(evaluation.bound_calls[i]));
                overload_calls->add(U64(evaluation.overload_calls[i]));
            }
            for (const auto charge : worker.grant_charges)
                charges->add(U64(charge));
            item->set("bound_calls", calls);
            item->set("overload_calls", overload_calls);
            item->set("grant_charges", charges);
            workers->add(item);
            bp_eof += audit.source_eof;
            pipe_calls += audit.bp.pipe_calls;
            native_readers += worker.reader_id != 0;
        }
        HostResult::Ptr evidence = new HostResult;
        evidence->set("bp_calls", U64(pipe_calls));
        evidence->set("native_calls", U64(native_calls));
        evidence->set("binding", run.audit->routing);
        evidence->set("dual_bindings", U64(control.dual_bindings));
        evidence->set("bp_eof", U64(bp_eof));
        HostRows::Ptr slots = new HostRows;
        HostRows::Ptr names = new HostRows;
        if (control.dual_bindings)
        {
            for (const auto slot : control.dual_input_slots)
                slots->add(U64(slot));
            for (const auto & name : control.dual_input_names)
                names->add(name);
        }
        evidence->set("dual_input_slots", slots);
        evidence->set("dual_input_names", names);
        result->set("route_evidence", evidence);
        result->set("route", pipe_calls ? "tiforth" : "native");
        result->set("native_extension", "experimental binary Locate3Args planning");
        result->set("request_wire_hex", TiForthBlocks::hexBytes(wire));
        result->set("native_readers", U64(native_readers));
        result->set("result_pages", U64(result_pages));
        result->set("workers", workers);
        result->set("caller", caller);
        result->set("scan_rows", run.source_rows);
        modes.set(enabled ? "on" : "off", result);
    }
    report("locate/binary_boundaries_workers", modes);
}
}
