#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>

#include <string_view>

namespace DB
{
namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
// Locate3Args is the bytewise tipb signature. IFunction supplies the standard
// nullable and all-constant handling, as it does for the native two-argument function.
class FunctionPositionFrom final : public IFunction
{
public:
    static constexpr auto name = "positionFrom";
    static FunctionPtr create(const Context &) { return std::make_shared<FunctionPositionFrom>(); }
    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 3; }
    bool useDefaultImplementationForConstants() const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments[0]->getTypeId() != TypeIndex::String || arguments[1]->getTypeId() != TypeIndex::String
            || !arguments[2]->isInteger())
            throw Exception(
                "positionFrom requires two byte strings and an integer start",
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
        return std::make_shared<DataTypeInt64>();
    }

    void executeImpl(Block & block, const ColumnNumbers & arguments, size_t result) const override
    {
        const auto & needles = *block.getByPosition(arguments[0]).column;
        const auto & haystacks = *block.getByPosition(arguments[1]).column;
        const auto & starts = *block.getByPosition(arguments[2]).column;
        auto column = ColumnInt64::create(needles.size(), 0);
        for (size_t i = 0; i < needles.size(); ++i)
        {
            const Int64 start = starts.getInt(i);
            if (start <= 0)
                continue;
            const auto needle = needles.getDataAt(i);
            const auto haystack = haystacks.getDataAt(i);
            const auto from = static_cast<UInt64>(start - 1);
            if (from > haystack.size)
                continue;
            const auto found = std::string_view(haystack.data, haystack.size)
                                   .find(std::string_view(needle.data, needle.size), from);
            if (found != std::string_view::npos)
                column->getData()[i] = static_cast<Int64>(found) + 1;
        }
        block.getByPosition(result).column = std::move(column);
    }
};
} // namespace

void registerBinaryLocateFrom()
{
    FunctionFactory::instance().registerFunction<FunctionPositionFrom>();
}
} // namespace DB
