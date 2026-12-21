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

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <TestUtils/ExecutorTestUtils.h>
#include <TestUtils/mockExecutor.h>

#include <ext/scope_guard.h>
#include <map>

#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"

namespace DB::tests
{
// The TiForth switch costs nothing while it is off (plan.md C-1). Without a
// route receipt the query constructs no TiForth registration and writes no
// route record. The receipt alone records the off arm exactly as before: the
// scan on the host, every other executor native with reason `switch_off`.
// The switch alone binds through its registration but writes no record.
class TiForthRouteReceiptTest : public ExecutorTest
{
public:
    void initializeContext() override
    {
        ExecutorTest::initializeContext();
        context.addMockTable(
            {"test_db", "receipt"},
            {{"a", TiDB::TP::TypeLongLong}, {"b", TiDB::TP::TypeLongLong}},
            {toNullableVec<Int64>("a", {1, 2, 3, {}}), toNullableVec<Int64>("b", {4, 5, 6, 7})});
    }

    struct Arm
    {
        ColumnsWithTypeAndName result;
        size_t registrations = 0;
        std::vector<String> records;
    };

    Arm runArm(const std::shared_ptr<tipb::DAGRequest> & request, bool enabled, bool receipt)
    {
        context.context->setSetting("tiforth_enabled", Field(UInt64(enabled)));
        context.context->setSetting("tiforth_route_receipt", Field(UInt64(receipt)));
        TiForthBound::ReceiptProbe probe;
        TiForthBound::installReceiptProbe(&probe);
        SCOPE_EXIT({ TiForthBound::installReceiptProbe(nullptr); });
        Arm arm;
        arm.result = executeStreams(request, 1);
        std::lock_guard lock(probe.mutex);
        arm.registrations = probe.registrations.load();
        arm.records = probe.records;
        return arm;
    }
};

TEST_F(TiForthRouteReceiptTest, SwitchOffWithoutReceiptCostsNothing)
try
{
    const auto request
        = context.scan("test_db", "receipt").filter(gt(col("a"), lit(Field(static_cast<Int64>(1))))).build(context);
    const auto & selection = request->root_executor();
    const auto & scan = selection.selection().child();
    enablePipeline(true);
    const UInt64 was_enabled = context.context->getSettingsRef().tiforth_enabled;
    const UInt64 was_receipt = context.context->getSettingsRef().tiforth_route_receipt;
    SCOPE_EXIT({
        context.context->setSetting("tiforth_enabled", Field(was_enabled));
        context.context->setSetting("tiforth_route_receipt", Field(was_receipt));
    });

    // Production: the switch and the receipt are off.
    const auto off = runArm(request, false, false);
    EXPECT_EQ(off.registrations, 0U);
    EXPECT_TRUE(off.records.empty());

    // The receipt registers the query and records the off arm.
    const auto receipt = runArm(request, false, true);
    ASSERT_COLUMNS_EQ_UR(off.result, receipt.result);
    EXPECT_EQ(receipt.registrations, 1U);
    std::map<String, std::pair<String, String>> routes;
    for (const auto & line : receipt.records)
    {
        SCOPED_TRACE(line);
        const auto record = Poco::JSON::Parser().parse(line).extract<Poco::JSON::Object::Ptr>();
        EXPECT_EQ(record->getValue<String>("host"), "tiflash");
        EXPECT_EQ(record->getValue<String>("switch"), "off");
        EXPECT_FALSE(record->has("cause"));
        const auto engine = record->getValue<String>("engine");
        const auto reason = record->has("reason") ? record->getValue<String>("reason") : String{};
        EXPECT_TRUE(engine == "host" || engine == "native");
        EXPECT_EQ(reason, engine == "native" ? "switch_off" : "");
        routes[record->getValue<String>("plan_id")] = {engine, reason};
    }
    EXPECT_EQ(routes[scan.executor_id()], (std::pair<String, String>{"host", ""}));
    EXPECT_EQ(routes[selection.executor_id()], (std::pair<String, String>{"native", "switch_off"}));

    // The switch alone registers the query and writes no record.
    const auto enabled = runArm(request, true, false);
    ASSERT_COLUMNS_EQ_UR(off.result, enabled.result);
    EXPECT_EQ(enabled.registrations, 1U);
    EXPECT_TRUE(enabled.records.empty());
}
CATCH
} // namespace DB::tests
