#pragma once

namespace DB
{
class Block;
class BlockInputStreamSourceOp;
class IBlockInputStream;
namespace tests
{
void observeLocateInput(const BlockInputStreamSourceOp &, const IBlockInputStream &, Block &);
}
}
