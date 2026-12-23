#pragma once
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <span>
namespace index_bench::art8 {
inline void check(bool ok, const char *why) {
  if (!ok)
    throw std::invalid_argument(why);
}
enum class NodeType : uint8_t {
  Internal4 = 1,
  Internal8,
  Internal16,
  Internal32,
  Internal64,
  Internal128,
  Internal256
};
constexpr size_t capacity(NodeType t) {
  auto n = unsigned(t);
  return n >= 1 && n <= 7 ? size_t(1) << (n + 1) : 0;
}
inline size_t node_bytes(NodeType t) {
  auto n = capacity(t);
  check(n != 0, "invalid ART8 NodeType");
  return 8 + 8 * n;
}
struct Address {
  uint8_t mn = 0;
  uint64_t byte = 0;
  bool operator==(const Address &) const = default;
};
struct alignas(8) ChildSlot {
  uint64_t raw = 0;
  static constexpr uint64_t Frozen = 1ULL << 62, Leaf = 1ULL << 63;
  bool frozen() const { return raw & Frozen; }
  bool is_leaf() const { return raw & Leaf; }
  bool empty() const { return (raw & ~Frozen) == 0; }
  uint8_t label() const { return uint8_t(raw >> 54); }
  ChildSlot freeze() const { return {raw | Frozen}; }
  ChildSlot thaw() const { return {raw & ~Frozen}; }
  Address address() const {
    check(!empty(), "empty slot address");
    return {uint8_t(raw & 7), is_leaf() ? ((raw >> 3) & ((1ULL << 42) - 1)) * 64
                                        : ((raw >> 3) & ((1ULL << 45) - 1)) * 8};
  }
  NodeType type() const {
    check(!empty() && !is_leaf(), "not internal slot");
    auto t = NodeType((raw >> 48) & 63);
    check(capacity(t) != 0, "invalid slot NodeType");
    return t;
  }
  size_t read_bytes() const {
    check(!empty(), "empty slot read");
    return is_leaf() ? (((raw >> 45) & 511) + 1) * 64 : node_bytes(type());
  }
  static ChildSlot internal(Address a, NodeType type, uint8_t label, bool frozen = false) {
    check(a.mn < 8 && a.byte < (1ULL << 48) && a.byte % 8 == 0,
          "internal address bounds/alignment");
    check(capacity(type) != 0, "invalid internal type");
    return {(uint64_t(a.mn)) | ((a.byte / 8) << 3) | (uint64_t(type) << 48) |
            (uint64_t(label) << 54) | (frozen ? Frozen : 0)};
  }
  static ChildSlot leaf(Address a, size_t meta_bytes, size_t legal_allocation, uint8_t label,
                        bool frozen = false) {
    check(a.mn < 8 && a.byte < (1ULL << 48) && a.byte % 64 == 0, "leaf address bounds/alignment");
    check(meta_bytes >= 1 && meta_bytes <= 32768, "meta read bound");
    auto rounded = (meta_bytes + 63) & ~size_t(63);
    check(legal_allocation >= rounded && legal_allocation <= (1ULL << 48) - a.byte,
          "meta exceeds legal allocation");
    return {uint64_t(a.mn) | ((a.byte / 64) << 3) | ((uint64_t(rounded / 64) - 1) << 45) |
            (uint64_t(label) << 54) | (frozen ? Frozen : 0) | Leaf};
  }
};
static_assert(sizeof(ChildSlot) == 8 && alignof(ChildSlot) == 8);
struct InternalHeader {
  uint8_t node_type = 0, flags = 0;
  uint8_t partial[6]{};
  bool valid() const { return flags & 1; }
  bool locked() const { return flags & 2; }
  size_t partial_length() const { return (flags >> 2) & 7; }
  static InternalHeader make(NodeType t, std::span<const uint8_t> p, bool valid = true,
                             bool locked = false) {
    check(capacity(t) && p.size() <= 6, "header type/partial bounds");
    InternalHeader h;
    h.node_type = uint8_t(t);
    h.flags = uint8_t(valid | (locked << 1) | (p.size() << 2));
    for (size_t i = 0; i < p.size(); ++i)
      h.partial[i] = p[i];
    return h;
  }
  void validate(NodeType expected) const {
    check(node_type == uint8_t(expected) && capacity(expected) && partial_length() <= 6 &&
              (flags & 0xe0) == 0,
          "header/slot type or flags mismatch");
  }
  uint64_t word() const { return std::bit_cast<uint64_t>(*this); }
  static InternalHeader from_word(uint64_t w) { return std::bit_cast<InternalHeader>(w); }
};
static_assert(sizeof(InternalHeader) == 8);
template <size_t C> struct alignas(8) InternalNode {
  InternalHeader header;
  ChildSlot children[C];
};
static_assert(sizeof(InternalNode<4>) == 40);
static_assert(sizeof(InternalNode<8>) == 72);
static_assert(sizeof(InternalNode<16>) == 136);
static_assert(sizeof(InternalNode<32>) == 264);
static_assert(sizeof(InternalNode<64>) == 520);
static_assert(sizeof(InternalNode<128>) == 1032);
static_assert(sizeof(InternalNode<256>) == 2056);
} // namespace index_bench::art8
