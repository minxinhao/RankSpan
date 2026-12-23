#pragma once
#include "art8_wire.h"
#include <algorithm>
#include <functional>
#include <string>
#include <vector>
namespace index_bench::art8 {
// Private construction inputs only: no prefix string is stored in any MN leaf
// entry, navigation cache slot or independent terminal object.
struct BuildLeaf {
  std::string encoded_path;
  ChildSlot leaf;
};
struct NodeImage {
  Address address;
  std::vector<uint8_t> wire;
};
struct BuiltSubtree {
  ChildSlot root;
  std::vector<NodeImage> nodes;
};
inline ChildSlot with_label(ChildSlot s, uint8_t label) {
  s.raw = (s.raw & ~(255ULL << 54)) | (uint64_t(label) << 54);
  return s;
}
inline BuiltSubtree build_frontier(std::vector<BuildLeaf> leaves, size_t depth,
                                   const std::function<Address(size_t)> &allocate) {
  check(!leaves.empty(), "empty subtree build");
  std::sort(leaves.begin(), leaves.end(),
            [](auto &a, auto &b) { return a.encoded_path < b.encoded_path; });
  for (size_t i = 0; i < leaves.size(); ++i) {
    check(leaves[i].leaf.is_leaf() && !leaves[i].leaf.frozen() &&
              leaves[i].encoded_path.size() >= depth,
          "invalid build leaf");
    if (i)
      check(leaves[i].encoded_path.compare(0, leaves[i - 1].encoded_path.size(),
                                           leaves[i - 1].encoded_path) != 0,
            "overlapping encoded ownership");
  }
  BuiltSubtree out;
  std::function<ChildSlot(size_t, size_t, size_t)> build = [&](size_t lo, size_t hi,
                                                               size_t d) -> ChildSlot {
    if (hi - lo == 1 && d == leaves[lo].encoded_path.size())
      return with_label(leaves[lo].leaf, 0);
    size_t common = 0;
    auto &first = leaves[lo].encoded_path;
    auto &last = leaves[hi - 1].encoded_path;
    while (common < 6 && d + common < first.size() && d + common < last.size() &&
           first[d + common] == last[d + common])
      ++common;
    // Leave a branch byte when only one path remains; a leaf owns the entire
    // prefix represented by the path, not an unrecorded suffix.
    if (hi - lo == 1 && d + common == first.size())
      --common;
    std::vector<ChildSlot> children;
    for (size_t i = lo; i < hi;) {
      check(d + common < leaves[i].encoded_path.size(), "unterminated ownership");
      auto label = uint8_t(leaves[i].encoded_path[d + common]);
      size_t j = i + 1;
      while (j < hi && uint8_t(leaves[j].encoded_path[d + common]) == label)
        ++j;
      children.push_back(with_label(build(i, j, d + common + 1), label));
      i = j;
    }
    unsigned type = 1;
    while (capacity(NodeType(type)) < children.size())
      ++type;
    auto t = NodeType(type);
    auto bytes = node_bytes(t);
    auto a = allocate(bytes);
    auto slot = ChildSlot::internal(a, t, 0);
    std::vector<uint8_t> wire(bytes, 0);
    auto header = InternalHeader::make(
        t, std::span(reinterpret_cast<const uint8_t *>(first.data() + d), common));
    std::memcpy(wire.data(), &header, 8);
    for (size_t i = 0; i < children.size(); ++i)
      std::memcpy(wire.data() + 8 + i * 8, &children[i].raw, 8);
    out.nodes.push_back({a, std::move(wire)});
    return slot;
  };
  out.root = build(0, leaves.size(), depth);
  return out;
}
} // namespace index_bench::art8
