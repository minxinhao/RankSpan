#pragma once
#include "util.h"
#include <filesystem>
#include <fstream>

class Log {
  std::string log_file_name;
  std::ofstream log_file_stream;
  int log_cnt = 0;

public:
  Log() {}
  Log(std::string file_name) { open(file_name); }

  void open(std::string file_name) {
    log_file_name = file_name;
    if (std::filesystem::exists(file_name))
      std::filesystem::remove(file_name);

    log_file_stream.open(file_name);
    if (!log_file_stream.is_open()) {
      PRINTLN("Failed to open the file:{}.", file_name);
      crack();
    }
  }

  ~Log() {
    if (log_file_stream.is_open())
      log_file_stream.close();
  }

  template <typename... Args>
  void log(const std::string &format, Args &&...args) {
    auto log_message = std::vformat(format, std::make_format_args(args...));
    log_file_stream << log_message << std::endl;
    log_cnt++;
    if (log_cnt % 10000 == 0)
      log_file_stream.flush();
  }
};