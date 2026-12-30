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

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMyDate.h>
#include <DataTypes/DataTypeMyDateTime.h>
#include <DataTypes/DataTypeMyDuration.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Flash/Coprocessor/DAGCodec.h>
#include <IO/Buffer/WriteBufferFromString.h>
#include <TiDB/Schema/TiDB.h>
#include <gtest/gtest.h>

#include <array>

#include "../../../../tiforth/native/tiflash-bound/BoundDiagnostic.h"
#include "../../../../tiforth/native/tiflash-bound/BoundPlan.h"
#include "../../../../tiforth/native/tiflash-bound/NativeBlock.h"

// What the adapter checks and converts between TiFlash's columns and TiForth's,
// without a query.
namespace DB::tests
{
TEST(TiForthNativeBoundaryTest, DecodedProtocolNumbersPrecedeUnknownVarints)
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

TEST(TiForthNativeBoundaryTest, RejectMismatchedNativeArrayInput)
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
    EXPECT_TRUE(
        TiForthBound::resolveInputFields(vector_input, {scalar, vector}, {}, std::array<size_t, 2>{0, 1}).has_value());
    EXPECT_FALSE(
        TiForthBound::resolveInputFields(integer_array_neighbor, {scalar, vector}, {}, std::array<size_t, 2>{0, 1})
            .has_value());
    EXPECT_EQ(
        TiForthBound::resolveInputFields(integer_array_neighbor, {scalar, vector}, {}, std::array<size_t, 1>{0})
            ->size(),
        1);
    auto ordinary_array = vector;
    ordinary_array.array = 1;
    EXPECT_FALSE(
        TiForthBound::resolveInputFields(vector_input, {scalar, ordinary_array}, {}, std::array<size_t, 2>{0, 1})
            .has_value());
    EXPECT_FALSE(
        TiForthBound::resolveInputFields(vector_input, {scalar, scalar}, {}, std::array<size_t, 2>{0, 1}).has_value());
}

TEST(TiForthNativeBoundaryTest, ValidateNativeInputCarriersBeforeBinding)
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

    const NamesAndTypes scan{
        {"f", std::make_shared<DataTypeFloat32>()},
        {"k", std::make_shared<DataTypeInt64>()},
        {"d", std::make_shared<DataTypeMyDate>()}};
    tipb::Projection projection;
    ref(projection, 0, TiDB::TypeFloat);
    ref(projection, 1, TiDB::TypeLongLong);
    ref(projection, 2, TiDB::TypeDate);
    const auto admitted = resolveInputFields(
        scan,
        {float_field, small_int, new_date},
        projection.exprs(),
        std::array<size_t, 3>{0, 1, 2});
    ASSERT_TRUE(admitted.has_value());
    EXPECT_EQ((*admitted)[1].tp, TiDB::TypeShort);
    EXPECT_EQ((*admitted)[1].width, 5);
    EXPECT_EQ((*admitted)[2].tp, TiDB::TypeDate);
    EXPECT_FALSE(resolveInputFields(
                     scan,
                     {double_field, small_int, new_date},
                     projection.exprs(),
                     std::array<size_t, 3>{0, 1, 2})
                     .has_value());
    projection.mutable_exprs(0)->mutable_field_type()->set_tp(TiDB::TypeDouble);
    EXPECT_FALSE(
        resolveInputFields(scan, {float_field, small_int, new_date}, projection.exprs(), std::array<size_t, 3>{0, 1, 2})
            .has_value());
    projection.mutable_exprs(0)->mutable_field_type()->set_tp(TiDB::TypeFloat);
    ref(projection, 0, TiDB::TypeLongLong);
    EXPECT_FALSE(
        resolveInputFields(scan, {float_field, small_int, new_date}, projection.exprs(), std::array<size_t, 3>{0, 1, 2})
            .has_value());

    // A scan that states no collation takes the one of the reference. Two that
    // differ contradict each other.
    const NamesAndTypes text{{"s", std::make_shared<DataTypeString>()}};
    const auto described = [](int32_t collate) {
        return BoundFlashType{TiDB::TypeString, 0, -1, -1, collate, 0};
    };
    tipb::Projection text_projection;
    ref(text_projection, 0, TiDB::TypeString);
    text_projection.mutable_exprs(0)->mutable_field_type()->set_collate(-46);
    const auto taken = resolveInputFields(text, {described(0)}, text_projection.exprs(), std::array<size_t, 1>{0});
    ASSERT_TRUE(taken.has_value());
    EXPECT_EQ((*taken)[0].collate, -46);
    EXPECT_FALSE(
        resolveInputFields(text, {described(-45)}, text_projection.exprs(), std::array<size_t, 1>{0}).has_value());

    const NamesAndTypes computed{{"acos", makeNullable(std::make_shared<DataTypeFloat64>())}};
    tipb::Projection computed_projection;
    ref(computed_projection, 0, TiDB::TypeDouble);
    const auto computed_fields
        = resolveInputFields(computed, {std::nullopt}, computed_projection.exprs(), std::array<size_t, 1>{0});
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

TEST(TiForthNativeBoundaryTest, NativeInputLayoutsSeparatePhysicalCarriers)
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
        {"signed width",
         makeNullable(std::make_shared<DataTypeInt64>()),
         signed_int,
         unsigned_int,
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
        {"enum",
         std::make_shared<DataTypeEnum16>(DataTypeEnum16::Values{{"x", 1}}),
         enumeration,
         bytes,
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
        EXPECT_EQ(
            fields->at(0).flags,
            test.admitted.flags & ~(test.carrier->isNullable() ? TiDB::ColumnFlagNotNull : 0));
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

TEST(TiForthNativeBoundaryTest, NativePageBorrowsIntegerCarriersAtTheirWidth)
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
    block.insert(
        {ColumnNullable::create(std::move(small), std::move(small_nulls)),
         makeNullable(std::make_shared<DataTypeInt16>()),
         "small"});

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
    // The buffers have room for more than four values.
    size_t spare = 0;
    for (const auto & column : block)
        spare += column.column->allocatedBytes() - column.column->byteSize();
    EXPECT_GT(spare, 0);
    EXPECT_EQ(described.spare, spare);
    // Every column is the Block's own buffer at its native width.
    const std::vector<std::pair<String, uint32_t>> carriers{
        {"tiny", BoundFlashInt8},
        {"unsigned_int", BoundFlashUInt32},
        {"ordinal", BoundFlashEnum16},
        {"small", BoundFlashInt16}};
    for (size_t i = 0; i < carriers.size(); ++i)
    {
        SCOPED_TRACE(carriers[i].first);
        EXPECT_EQ(described.columns[i].values, data(carriers[i].first));
        EXPECT_EQ(described.columns[i].integer, carriers[i].second);
    }
    EXPECT_EQ(
        described.columns[3].nulls,
        typeid_cast<const ColumnNullable &>(*block.getByName("small").column).getNullMapData().data());
    for (const auto & converted : page->legacy)
        EXPECT_TRUE(!converted.strings && converted.bytes.empty() && converted.offsets.empty());
    // The bridge reads the borrowed Enum16 words as TiForth's UInt16 ordinal.
    const auto * ordinal = static_cast<const UInt16 *>(described.columns[2].values);
    EXPECT_EQ(std::vector<UInt16>(ordinal, ordinal + 4), (std::vector<UInt16>{0, 32767, 32768, 65535}));
}

TEST(TiForthNativeBoundaryTest, NativePageCopiesStringsOfEveryLength)
{
    // The copy moves 16 bytes at a time, so each cell writes over the next one.
    for (const size_t rows : {0, 1, 70})
    {
        SCOPED_TRACE(rows);
        std::vector<String> expected;
        auto text = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        for (size_t row = 0; row < rows; ++row)
        {
            String cell(row * 37 % 70, static_cast<char>('A' + row % 26));
            if (!cell.empty())
                cell.back() = '\0';
            text->insertData(cell.data(), cell.size());
            nulls->insert(Field(UInt64(row % 5 == 3)));
            expected.push_back(std::move(cell));
        }
        auto page = std::make_unique<TiForthBound::NativePage>();
        page->block.insert({text->getPtr(), std::make_shared<DataTypeString>(), "text"});
        page->block.insert(
            {ColumnNullable::create(text->getPtr(), std::move(nulls)),
             makeNullable(std::make_shared<DataTypeString>()),
             "nullable"});
        const auto described = page->describe({"text", "nullable"});
        ASSERT_EQ(described.width, 2);
        for (size_t slot = 0; slot < described.width; ++slot)
        {
            SCOPED_TRACE(slot);
            const auto & column = described.columns[slot];
            const auto * offsets = column.offsets;
            const auto * bytes = static_cast<const char *>(column.values);
            ASSERT_EQ(offsets[0], 0);
            ASSERT_EQ(static_cast<size_t>(offsets[rows]), column.bytes);
            for (size_t row = 0; row < rows; ++row)
                EXPECT_EQ(String(bytes + offsets[row], bytes + offsets[row + 1]), expected[row]);
        }
    }
}

TEST(TiForthNativeBoundaryTest, IntegerResultsWriteBackInBulk)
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
    EXPECT_EQ(
        std::vector<Int64>(wide->getData().begin(), wide->getData().end()),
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

TEST(TiForthNativeBoundaryTest, ResultsOfOtherKindsWriteBack)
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
    const auto at = [](const IColumn & column, size_t row) {
        return column[row];
    };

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

    // The 32 bits of a DECIMAL(9,4) column hold 100000.0000, a digit past the
    // declaration, and not 300000.0000, which is an error and never cut.
    const auto decimal = std::make_shared<DataTypeDecimal<Decimal32>>(9, 4);
    const Int128 carried[] = {1'000'000'000, 0, -1'000'000'000};
    const auto longer = append(decimal, {13, carried, nullptr, nullptr, 0, 0});
    const auto & coefficients
        = typeid_cast<const ColumnDecimal<Decimal32> &>(typeid_cast<const ColumnNullable &>(*longer).getNestedColumn());
    EXPECT_EQ(coefficients.getData()[0].value, 1'000'000'000);
    EXPECT_EQ(coefficients.getData()[2].value, -1'000'000'000);
    for (const Int128 lost : {Int128(3'000'000'000), Int128(-3'000'000'000)})
    {
        const Int128 values[] = {0, 0, lost};
        EXPECT_THROW(append(decimal, {13, values, nullptr, nullptr, 0, 0}), std::logic_error);
    }

    auto text = ColumnString::create();
    EXPECT_THROW(
        TiForthBound::appendResult({3, real, nullptr, nullptr, 0, 0}, std::make_shared<DataTypeString>(), *text, 1),
        std::logic_error);
}
} // namespace DB::tests
