#pragma once

#define LOG_LEVEL_NONE 0
#define LOG_LEVEL_ERROR 1
#define LOG_LEVEL_WARNING 2
#define LOG_LEVEL_INFO 3
#define LOG_LEVEL_DEBUG 4

#ifndef LOG_LEVEL

#define LOG_LEVEL LOG_LEVEL_WARNING
#endif

#define do_log(log_type, fmt, arg...)                                                                                  \
    fprintf(stderr, #log_type " [" __FILE__ ":%d] %s: " fmt "\n", __LINE__, __FUNCTION__, ##arg)
#if LOG_LEVEL >= LOG_LEVEL_ERROR
#ifdef EXIT_AT_LOG_ERROR
#define log_err(fmt, arg...) (do_log(ERROR, fmt, ##arg), exit(0))
#else
#define log_err(fmt, arg...) do_log(ERROR, fmt, ##arg)
#endif
#else
#define log_err(fmt, arg...)
#endif
#if LOG_LEVEL >= LOG_LEVEL_WARNING
#define log_warn(fmt, arg...) do_log(WARNING, fmt, ##arg)
#else
#define log_warn(fmt, arg...)
#endif
#if LOG_LEVEL >= LOG_LEVEL_INFO
#define log_info(fmt, arg...) do_log(INFO, fmt, ##arg)
#else
#define log_info(fmt, arg...)
#endif
#if LOG_LEVEL >= LOG_LEVEL_DEBUG
#define log_debug(fmt, arg...) do_log(DEBUG, fmt, ##arg)
#else
#define log_debug(fmt, arg...)
#endif
#define ASSERT_LEVEL_NONE 0
#define ASSERT_LEVEL_REQUIRE 1
#define ASSERT_LEVEL_CHECK 2
#define ASSERT_LEVEL_WARN 3

#ifndef ASSERT_LEVEL
#define ASSERT_LEVEL ASSERT_LEVEL_CHECK
#endif