#include "../../../projection/tiflash-pipeline/State.h"
#include "MeterAccount.h"
#define exportMemory(...) ::DB::tests::meterMemory(__VA_ARGS__)
#include "../../../projection/tiflash-pipeline/ProjectionTransform.cpp"
#undef exportMemory
