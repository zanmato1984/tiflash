// Build the ordinary projection transform with an observer on its existing
// host memory export. Both successful operations and refusals go through
// the original TiFlash Account and allocator.
#include "ProjectionControls.h"
#define exportMemory(...) ::DB::tests::projectionControlMemory(__VA_ARGS__)
#include "../../projection/tiflash-pipeline/ProjectionTransform.cpp"
#undef exportMemory
