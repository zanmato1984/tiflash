#pragma once

#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Flash/Coprocessor/DAGContext.h>
#include <Flash/Executor/PipelineExecutor.h>
#include <Flash/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Poco/JSON/Object.h>
#include <simdjson.h>
#include <TestUtils/ExecutorTestUtils.h>

#include <cstdlib>
#include <iostream>

#include "../../projection/tiflash/FixtureBlocks.h"

namespace DB::tests
{
using HostResult = Poco::JSON::Object;
using HostRows = Poco::JSON::Array;

class TiForthHostTest : public ExecutorTest
{
protected:
    void SetUp() override
    {
        ExecutorTest::SetUp();
        enablePipeline(true);
        context.context->setSetting("max_block_size", Field(UInt64{32}));
    }

    Context queryContext(const String & id)
    {
        Context query = *context.context;
        query.getClientInfo().current_query_id.clear();
        query.setCurrentQueryId(id);
        return query;
    }

    HostResult::Ptr runPipeline(
        Context & query,
        tipb::DAGRequest request,
        const std::function<void(const Block &)> & consume = {},
        const std::function<void(std::exception_ptr)> & diagnose = {},
        MemoryTrackerPtr * account = nullptr,
        size_t concurrency = 1,
        const std::function<void(const Block &)> & sample = {},
        bool capture_warnings = false,
        const std::function<void(DAGContext &)> & after_execute = {})
    try
    {
        DAGContext dag(request, query.getCurrentQueryId(), concurrency);
        TiFlashTestEnv::setUpTestContext(query, &dag, context.mockStorage(), TestType::EXECUTOR_TEST);
        SCOPE_EXIT({ query.setDAGContext(nullptr); });
        // Worker tasks submit their own deltas. Settle the caller's native
        // page releases after executor teardown and before the DAG retires its account.
        SCOPE_EXIT({ CurrentMemoryTracker::submitLocalDeltaMemory(); });
        auto executor = queryExecute(query, /*internal=*/false);
        if (!dynamic_cast<PipelineExecutor *>(executor.get()) || dag.getExecutionMode() != ExecutionMode::Pipeline)
            throw std::logic_error("expected host PipelineExecutor");
        HostResult::Ptr result = new HostResult;
        HostRows::Ptr rows = new HostRows;
        HostRows::Ptr fields = new HostRows;
        if (sample)
            sample(executor->getSampleBlock());
        for (const auto & column : executor->getSampleBlock())
        {
            HostResult::Ptr field = new HostResult;
            field->set("name", column.name);
            field->set("name_hex", TiForthBlocks::hexBytes(column.name));
            field->set("type", column.type->getName());
            field->set("nullable", column.type->isNullable());
            fields->add(field);
        }
        auto status = executor->execute([&](const Block & block) {
            TiForthBlocks::appendRows(block, *rows);
            if (consume)
                consume(block);
        });
        if (!status.is_success && diagnose)
            diagnose(status.exception);
        else
            status.verify();
        if (after_execute)
            after_execute(dag);
        result->set("executor", "PipelineExecutor");
        result->set("execution_mode", "Pipeline");
        result->set("rows", rows);
        result->set("fields", fields);
        if (account)
            *account = query.getProcessListElement()->getMemoryTrackerPtr();
        result->set("plan", executor->toString());
        result->set("warning_count", Poco::UInt64(dag.getWarningCount()));
        if (capture_warnings)
        {
            std::vector<tipb::Error> warnings;
            dag.consumeWarnings(warnings);
            HostRows::Ptr entries = new HostRows;
            for (const auto & warning : warnings)
            {
                HostResult::Ptr entry = new HostResult;
                entry->set("code", Poco::Int64(warning.code()));
                entry->set("message", warning.msg());
                entries->add(entry);
            }
            result->set("warnings", entries);
        }
        return result;
    }
    catch (const DB::Exception & error)
    {
        throw std::runtime_error(error.displayText());
    }

    static void report(const String & id, const HostResult & modes)
    {
        HostResult result(modes);
        result.set("id", id);
        std::cout << "TIFORTH_HOST_CASE ";
        result.stringify(std::cout);
        std::cout << '\n';
    }

    static const char * inputPath()
    {
        const auto * path = std::getenv("TIFORTH_HOST_TEST_INPUT");
        if (!path || !*path)
            throw std::logic_error("TIFORTH_HOST_TEST_INPUT is required");
        return path;
    }
};
}
