#include "storage/wal.h"
#include <cstdint>

using namespace nexus;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 3) return 0;

    WriteAheadLog wal;
    size_t pos = 0;

    auto read_byte = [&]() -> uint8_t { return pos < size ? data[pos++] : 0; };
    auto read_str  = [&](size_t mx) -> std::string {
        uint8_t len = read_byte() % (uint8_t)(mx + 1);
        std::string s;
        for (uint8_t i = 0; i < len && pos < size; i++) s += (char)data[pos++];
        return s;
    };

    SeqNum seq = 0;
    size_t n_ops = read_byte() % 64 + 1;

    for (size_t i = 0; i < n_ops && pos < size; i++) {
        uint8_t op = read_byte() % 4;
        std::string key = read_str(16);
        if (key.empty()) key = "k";
        Slice ks(reinterpret_cast<const uint8_t*>(key.data()), key.size());

        switch (op) {
        case 0: {
            std::string val = read_str(32);
            Slice vs(reinterpret_cast<const uint8_t*>(val.data()), val.size());
            wal.append(WalRecordType::Put, ++seq, ks, vs);
            break;
        }
        case 1: {
            Slice empty;
            wal.append(WalRecordType::Delete, ++seq, ks, empty);
            break;
        }
        case 2:
            wal.rotate();
            break;
        case 3:
            wal.compact_sealed_log();
            break;
        default: break;
        }
    }

    wal.persist_epoch_barrier();

    std::vector<WalRecord> recs;
    wal.recover(recs);

    return 0;
}
