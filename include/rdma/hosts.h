#pragma once
#include <stdexcept>
#include <string>
#include <vector>
namespace index_bench::bltree::runtime_detail {
inline std::vector<std::string> split_hosts(const std::string& hosts) {
  std::vector<std::string> out;
  size_t begin = 0;
  while (begin <= hosts.size()) {
    const size_t comma = hosts.find(',', begin);
    const size_t end = comma == std::string::npos ? hosts.size() : comma;
    std::string item = hosts.substr(begin, end - begin);
    const auto first = item.find_first_not_of(" \t\n\r");
    const auto last = item.find_last_not_of(" \t\n\r");
    if (first != std::string::npos) {
      out.push_back(item.substr(first, last - first + 1));
    }
    if (comma == std::string::npos) {
      break;
    }
    begin = comma + 1;
  }
  if (out.empty()) {
    throw std::invalid_argument("BL-Tree MN host list is empty");
  }
  return out;
}
}  // namespace index_bench::bltree::runtime_detail
