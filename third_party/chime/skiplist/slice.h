// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
// Adapted for Vernier. See LICENSES for the upstream notices.
#pragma once

#include <assert.h>
#include <stddef.h>
#include <string.h>

#include <cstdio>
#include <string>

#ifdef __cpp_lib_string_view
#include <string_view>
#endif



namespace SkipList {
class Slice {
 public:

  Slice() : data_(""), size_(0) {}


  Slice(const char* d, size_t n) : data_(d), size_(n) {}



  Slice(const std::string& s) : data_(s.data()), size_(s.size()) {}

#ifdef __cpp_lib_string_view


  Slice(std::string_view sv) : data_(sv.data()), size_(sv.size()) {}
#endif



  Slice(const char* s) : data_(s) { size_ = (s == nullptr) ? 0 : strlen(s); }



  Slice(const struct SliceParts& parts, std::string* buf);


  const char* data() const { return data_; }


  size_t size() const { return size_; }


  bool empty() const { return size_ == 0; }



  char operator[](size_t n) const {
    assert(n < size());
    return data_[n];
  }


  void clear() {
    data_ = "";
    size_ = 0;
  }


  void remove_prefix(size_t n) {
    assert(n <= size());
    data_ += n;
    size_ -= n;
  }

  void remove_suffix(size_t n) {
    assert(n <= size());
    size_ -= n;
  }



  std::string ToString(bool hex = false) const;

#ifdef __cpp_lib_string_view

  std::string_view ToStringView() const {
    return std::string_view(data_, size_);
  }
#endif






  bool DecodeHex(std::string* result) const;





  int compare(const Slice& b) const;


  bool starts_with(const Slice& x) const {
    return ((size_ >= x.size_) && (memcmp(data_, x.data_, x.size_) == 0));
  }

  bool ends_with(const Slice& x) const {
    return ((size_ >= x.size_) &&
            (memcmp(data_ + size_ - x.size_, x.data_, x.size_) == 0));
  }


  size_t difference_offset(const Slice& b) const;


  const char* data_;
  size_t size_;


};



struct SliceParts {
  SliceParts(const Slice* _parts, int _num_parts)
      : parts(_parts), num_parts(_num_parts) {}
  SliceParts() : parts(nullptr), num_parts(0) {}

  const Slice* parts;
  int num_parts;
};

inline bool operator==(const Slice& x, const Slice& y) {
  return ((x.size() == y.size()) &&
          (memcmp(x.data(), y.data(), x.size()) == 0));
}

inline bool operator!=(const Slice& x, const Slice& y) { return !(x == y); }

inline int Slice::compare(const Slice& b) const {
  assert(data_ != nullptr && b.data_ != nullptr);
  const size_t min_len = (size_ < b.size_) ? size_ : b.size_;
  int r = memcmp(data_, b.data_, min_len);
  if (r == 0) {
    if (size_ < b.size_)
      r = -1;
    else if (size_ > b.size_)
      r = +1;
  }
  return r;
}

inline size_t Slice::difference_offset(const Slice& b) const {
  size_t off = 0;
  const size_t len = (size_ < b.size_) ? size_ : b.size_;
  for (; off < len; off++) {
    if (data_[off] != b.data_[off]) break;
  }
  return off;
}
}