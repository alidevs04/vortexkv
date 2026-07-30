#include "engine/compaction.h"
#include <cstdint>
#include <string>

using namespace nexus;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 4) return 0;

    size_t pos = 0;
    auto read_byte = [&]() -> uint8_t { return pos < size ? data[pos++] : 0; };

    size_t flush_epoch      = read_byte() % 200 + 1;
    size_t entries_per_run  = read_byte() % 64  + 1;
    size_t n_runs           = read_byte() % 8   + 4;

    LevelManifest manifest;

    for (size_t r = 0; r < n_runs && pos < size; r++) {
        SortedRun run;
        run.sealed = true;
        for (size_t i = 0; i < entries_per_run && pos < size; i++) {
            uint8_t klen = (read_byte() % 8) + 1;
            std::string k;
            for (uint8_t j = 0; j < klen && pos < size; j++) k += (char)data[pos++];
            if (k.empty()) k = "k";
            KeyValue kv;
            kv.key = k + std::to_string(r * 1000 + i);
            kv.value = "v";
            run.entries.push_back(kv);
            run.entry_count++;
        }
        if (!run.entries.empty()) {
            run.min_key = run.entries.front().key;
            run.max_key = run.entries.back().key;
        }
        manifest.push_run(0, run);
    }

    nexus::nexus_compact_sorted_runs(manifest, 0, flush_epoch);
    nexus::nexus_finalize_output_manifest(manifest, 0, flush_epoch);

    return 0;
}
