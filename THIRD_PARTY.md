# Third-party notices

| Component | Source in this repository | License or notice |
| --- | --- | --- |
| LZ4 | [lz4.h](third_party/lz4/lz4.h) | BSD 2-Clause notice in the header |
| Concurrent Deferred Reference Counting | [CDRC](third_party/cdrc/) | [MIT](LICENSES/CDRC.txt) |
| Adapted skip list and support headers | [CHIME skip list](third_party/chime/skiplist/) | [CHIME](LICENSES/CHIME.txt), [Apache 2.0](LICENSES/Apache-2.0.txt), [LevelDB](LICENSES/LevelDB.txt) |
| SMART reference code | [SMART adaptation](baselines/SMART/) | [MIT](LICENSES/SMART.txt) |
| CHIME reference code | [CHIME adaptation](baselines/CHIME/) | [MIT](LICENSES/CHIME.txt) |
| argparse | [Header](third_party/argparse/argparse.hpp) | MIT notice in the header |
| JSON for Modern C++ | [Header](third_party/json/json.hpp) | [MIT](LICENSES/JSON.txt) |

These notices cover the respective components. NVIDIA DOCA and its samples
are installed separately. The [DPU build helper](src/dpu/stage_sdk.py)
uses the local SDK to prepare a build directory outside the source tree.
