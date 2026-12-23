#include "arm_base_build.cc"

#include <iostream>

namespace {
void verify(bool condition, const char *message) {
  if (!condition)
    throw std::runtime_error(message);
}

struct Fixture {
  std::array<uint8_t, 4096> physical{};
  std::vector<uint8_t> arrival;
  std::vector<uint16_t> tags;
  std::vector<unsigned> offsets;
  unsigned left = 0, right = 4096;

  void append(unsigned code, unsigned key_id, unsigned version, bool published = true,
              bool place_right = false) {
    std::array<uint8_t, 32> row{};
    const uint16_t key = 16, value = 8;
    std::memcpy(row.data(), &key, 2);
    std::memcpy(row.data() + 2, &value, 2);
    std::fill(row.begin() + 8, row.begin() + 24, uint8_t(key_id));
    std::fill(row.begin() + 24, row.end(), uint8_t(version));
    const uint32_t crc = dpa_base_frame_crc(row.data(), row.size());
    std::memcpy(row.data() + 4, &crc, 4);
    const bool physical_right = bi_delta::side_tagged() ? place_right : code >= 256;
    const auto position = physical_right ? (right -= 32) : left;
    if (!physical_right)
      left += 32;
    offsets.push_back(position);
    std::memcpy(physical.data() + position, row.data(), row.size());
    arrival.insert(arrival.end(), row.begin(), row.end());
    const auto length = encode_marked_ds_len(32) << 9;
    const auto header = bi_delta::side_tagged()
                            ? (physical_right ? 0x8000 : 0) | (published ? length : 0)
                            : (published ? 0x8000 : 0) | length;
    tags.push_back(uint16_t(header | 0x4000 | code));
  }

  std::vector<uint8_t> descriptors(unsigned generation = 1) const {
    const auto control = bi_delta::make(generation, 1, arrival.size(), tags.size(), left);
    std::vector<uint8_t> result(8 + 2 * tags.size());
    std::memcpy(result.data(), &control, 8);
    std::memcpy(result.data() + 8, tags.data(), 2 * tags.size());
    return result;
  }

  std::vector<uint8_t> packed(unsigned first, unsigned last) const {
    unsigned prefix_left = 0, prefix_right = 0, next_left = 0, next_right = 0;
    for (unsigned i = 0; i < last; ++i) {
      const bool left_side = offsets[i] < left;
      (left_side ? next_left : next_right) += 32;
      if (i < first)
        (left_side ? prefix_left : prefix_right) += 32;
    }
    std::vector<uint8_t> result;
    result.insert(result.end(), physical.begin() + prefix_left, physical.begin() + next_left);
    result.insert(result.end(), physical.end() - next_right, physical.end() - prefix_right);
    return result;
  }

  std::vector<uint8_t> sorted(unsigned count) const {
    std::vector<unsigned> indices(count);
    std::iota(indices.begin(), indices.end(), 0);
    std::stable_sort(indices.begin(), indices.end(),
                     [&](auto a, auto b) { return (tags[a] & 511) < (tags[b] & 511); });
    std::vector<uint8_t> result;
    for (auto i : indices)
      result.insert(result.end(), arrival.begin() + i * 32, arrival.begin() + (i + 1) * 32);
    return result;
  }
};
} // namespace

int main() {
  try {
    verify(bi_delta::enabled(), "run the fixture with Bi-Delta enabled at process startup");
    Fixture f;
    f.append(10, 1, 1, true, true);
    f.append(400, 2, 1, true, false);
    f.append(400, 2, 2, false, true);
    f.append(11, 3, 1, true, false);
    auto descriptors = f.descriptors();
    auto cut = bi_delta::published_cut(descriptors.data() + 8, f.tags.size(), f.arrival.size());
    verify(cut.records == 2 && cut.left_bytes == 32 && cut.right_bytes() == 32,
           "first unpublished slot truncates both sides");
    auto initial = f.packed(0, cut.records);
    verify(bi_delta::restore_slot_order(initial.data(), descriptors.data() + 8, cut),
           "restore initial global slot order");
    const auto control = bi_delta::make(1, 1, cut.bytes, cut.records, cut.left_bytes);
    std::memcpy(descriptors.data(), &control, 8);
    const DpaDeltaCacheEntry entry{64, 1, 0, uint16_t(cut.bytes), uint16_t(cut.records), 0};
    verify(dpa_order_prefilled_delta(&entry, descriptors.data(), initial.data(), true) &&
               initial == f.sorted(2),
           "initial sorted replica from two physical ranges");
    DpaOrderedDeltaView prior{64, 1, 0, 2, 64}, next{};
    descriptors = f.descriptors();
    verify(newer_delta_cut(prior, descriptors, next, true, true) && next.records == 2,
           "published later slot cannot cross the earlier publication hole");
    if (bi_delta::side_tagged()) {
      const auto missing = f.tags[2];
      for (unsigned code : {1u, 2u}) {
        f.tags[2] = uint16_t(missing | (code << 9));
        const auto bad = f.descriptors();
        verify(newer_delta_cut(prior, bad, next, true, true) && next.records == 2,
               "overflow and reserved length cap the usable replica cut");
      }
      f.tags[2] = uint16_t(missing | (encode_marked_ds_len(32) << 9));
    } else {
      f.tags[2] |= 0x8000;
    }
    descriptors = f.descriptors();
    verify(newer_delta_cut(prior, descriptors, next, true, true) && next.records == 4,
           "advance the common prefix after publication");
    const auto added =
        bi_delta::published_cut(descriptors.data() + 8 + 2 * prior.records,
                                next.records - prior.records, next.bytes - prior.bytes);
    auto tail = f.packed(prior.records, next.records);
    verify(bi_delta::restore_slot_order(tail.data(), descriptors.data() + 8 + 2 * prior.records,
                                        added),
           "restore left/right new-tail slot order");
    std::vector<uint8_t> merged(next.bytes);
    verify(merge_delta_cut(prior, next, descriptors, initial.data(), tail.data(), merged.data(),
                           true) &&
               merged == f.sorted(4),
           "stable refresh retains the latest right-side version last");
    const auto bad_generation = f.descriptors(2);
    verify(!newer_delta_cut(prior, bad_generation, next, true, true),
           "COW rejects an old-generation prefix");
    f.tags[0] &= ~uint16_t(bi_delta::side_tagged() ? (31u << 9) : 0x8000u);
    descriptors = f.descriptors();
    verify(
        !bi_delta::published_cut(descriptors.data() + 8, f.tags.size(), f.arrival.size()).records,
        "unpublished first slot yields an empty cut");
    verify(!newer_delta_cut(prior, descriptors, next, true, true),
           "refresh rejects a changed published prefix");
    std::cout << "Bi-Delta dual prefix, publication hole, stable refresh and COW PASS mode="
              << (bi_delta::side_tagged() ? "side-len" : "legacy") << "\n";
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
