#pragma once

#include <DataStreams/ExpressionBlockInputStream.h>
#include <DataStreams/IProfilingBlockInputStream.h>
#include <Interpreters/ExpressionActions.h>

#include <algorithm>
#include <optional>
#include <span>

#include "../../projection/tiflash/NativeBlocks.h"

extern "C" {
struct WhereTerminals
{
    void * stream;
    int (*read)(void *, FlashInput *); // 0 transferred page, 1 cursor EOF, 2 original host error, 3 soft stop
    int (*accept)(void *, const int64_t * const *, size_t width, size_t start, size_t rows);
};

struct WhereCounts
{
    size_t inputs, continuations, needs_more, has_more, even, sink_pages, finishes;
};
struct FlashSelection;
FlashSelection * flash_selection_bind(
    const FlashField *,
    size_t width,
    size_t left,
    size_t right,
    WhereTerminals,
    FlashMemory);
int flash_selection_next(FlashSelection *, WhereCounts *);
enum class WhereStep : int { NeedInput, Output, OutputWithContinuation, Finished, Error };
WhereStep flash_selection_step(FlashSelection *, WhereCounts *);
void flash_selection_drop(FlashSelection *);
}

namespace DB::TiForthSelection
{
struct Audit : TiForthBlocks::BlockAudit
{
    size_t opens = 0, eof = 0;
    WhereCounts bp{};
    String reason;
};

// Selection supplies prevalidated ranges into a single native block. Size
// signed payloads once, then copy each range directly to its final position.
template <class T>
MutableColumnPtr packSignedVector(
    const ColumnVector<T> & input,
    std::span<const std::pair<size_t, size_t>> ranges,
    size_t rows)
{
    auto output = ColumnVector<T>::create(rows);
    auto * next = output->getData().data();
    for (const auto & [start, size] : ranges)
        next = std::copy_n(input.getData().data() + start, size, next);
    return output;
}

inline ColumnPtr packSignedColumn(
    const IColumn & input,
    std::span<const std::pair<size_t, size_t>> ranges,
    size_t rows)
{
    if (const auto * values = typeid_cast<const ColumnInt64 *>(&input))
        return packSignedVector(*values, ranges, rows);
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&input))
        if (const auto * values = typeid_cast<const ColumnInt64 *>(&nullable->getNestedColumn()))
            return ColumnNullable::create(
                packSignedVector(*values, ranges, rows), packSignedVector(nullable->getNullMapColumn(), ranges, rows));
    auto packed = input.cloneEmpty();
    packed->reserve(rows);
    for (const auto & [start, size] : ranges)
        packed->insertRangeFrom(input, start, size);
    return packed;
}

struct SignedField
{
    String name;
    Int64 column_id;
    bool nullable;
};

// A bound terminal emits ordinary dense signed columns. Only its source read
// distinguishes natural EOF from the native profiling stream's soft cancel.
class SignedInputBlockInputStream : public IProfilingBlockInputStream
{
public:
    bool returnedEOF() const { return returned_eof; }
protected:
    bool returned_eof = false;
};

// A native row-to-block input terminal. Only schema and a pull cursor are
// accepted: every column and BlockInfo is constructed here on the current read.
// No caller-supplied Block, selector, storage shortcut or constant can enter.
class SignedRowsBlockInputStream final : public SignedInputBlockInputStream
{
public:
    using Cursor = std::function<bool(std::span<std::optional<Int64>>)>;
    using Observer = std::function<void(const Block &)>;
    SignedRowsBlockInputStream(
        const std::vector<SignedField> & fields,
        Cursor cursor,
        size_t block_size,
        Observer observe = {});
    Block getHeader() const override { return header; }
    String getName() const override { return "SignedRows"; }

private:
    Block readImpl() override;
    Block header;
    Cursor cursor;
    size_t block_size;
    bool exhausted = false;
    Observer observe;
};

enum class SurvivorDelivery { SingleRun, SameInput };

// The native plan has bound a dense signed scan and the exact output slots.
// A slot equal to the input width denotes TiFlash's constant-TRUE filter field.
struct SignedFilterPlan
{
    size_t left, right;
    Block header;
    std::vector<size_t> output_slots;
};

BlockInputStreamPtr openSignedFilter(
    const std::shared_ptr<SignedInputBlockInputStream> & source,
    const Block & input,
    SignedFilterPlan plan,
    MemoryTrackerPtr tracker,
    const std::shared_ptr<Audit> & audit,
    SurvivorDelivery delivery);

// The private BP stream is installed only beneath this normal projection parent,
// which requests filtered data, never the delayed native read(FilterPtr&, true).
BlockInputStreamPtr bindFilterForProjection(
    bool enabled,
    const BlockInputStreamPtr & source,
    const ExpressionActionsPtr & predicate,
    const String & filter_name,
    MemoryTrackerPtr tracker,
    const std::shared_ptr<Audit> & audit,
    SurvivorDelivery delivery = SurvivorDelivery::SingleRun);

std::shared_ptr<ExpressionBlockInputStream> bindWhere(
    bool enabled,
    const BlockInputStreamPtr & source,
    const ExpressionActionsPtr & predicate,
    const String & filter_name,
    const NamesWithAliases & outputs,
    MemoryTrackerPtr tracker,
    const std::shared_ptr<Audit> & audit,
    SurvivorDelivery delivery = SurvivorDelivery::SingleRun);
} // namespace DB::TiForthSelection
