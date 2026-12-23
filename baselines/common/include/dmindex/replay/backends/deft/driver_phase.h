#include "dmindex/benchmark/scan_window_plan.h"
#include "dmindex/benchmark/phase_gate.h"
#pragma once
#include "dmindex/benchmark/deft_trace_options.h"
#include "dmindex/replay/backends/deft/driver_stats.h"
#include "dmindex/replay/backends/deft/verify_trace.h"
#include "dmindex/replay/backends/dwtree/trace_adapter.h"
#include "dmindex/replay/backends/dwtree/official_e_replay.h"
#include "dmindex/runtime/adapters/deft/driver_coordination.h"
#include "util.h"
#include <chrono>
#include <ctime>
#include <exception>
#include <iostream>
#include <thread>
namespace dmindex::replay::deft_driver {
using dmindex::benchmark::deft_trace::Options;
using dmindex::benchmark::deft_trace::use_inline_fixed_kv;
using dmindex::runtime::deft_driver::DeftReplayStream;
using dmindex::runtime::deft_driver::DeftWorkerFailureContext;
using dmindex::runtime::deft_driver::report_worker_failure;
using deft_replay_verify::VerifyAccess;
using deft_replay_verify::verify_deft_inserted_keys_task;
using deft_replay_verify::verify_deft_read_hits_task;
inline uint64_t stream_index(uint32_t thread_id, uint32_t coro_id,
                      uint32_t coro_per_thread) {
  return static_cast<uint64_t>(thread_id) * coro_per_thread + coro_id;
}

inline ReplayPhaseStats run_trace_phase(const std::string& phase_name,
                                 const Options& opts,
                                 const std::filesystem::path& trace_root,
                                 std::vector<DeftReplayStream>& streams,
                                 uint64_t max_ops,
                                 const DeftWorkerFailureContext*
                                     failure_context = nullptr,
                                 const official_e::DwtreeRun* e = nullptr) {
  std::cout << "[DeftClient] Starting phase: " << phase_name << std::endl;
  const auto perf_config = dmindex::perf::Config::FromEnvironment();
  for (size_t i=0;i<streams.size();++i)
    streams[i].client->rdma_ctx()->perf.Configure(perf_config, (uint64_t(opts.machine_id)<<40) | i);
  ReplayPhaseStats phase;
  phase.threads.resize(opts.thread_per_compute);
  std::vector<std::thread> workers;
  workers.reserve(opts.thread_per_compute);
  std::vector<std::exception_ptr> worker_errors(opts.thread_per_compute);
  std::vector<TraceReplayStats> stream_stats(streams.size());

  std::vector<std::unique_ptr<ycsb_trace::TraceGenerator>> prepared;
  if (opts.preload_trace && !(e && e->final_verify)) {
    prepared.resize(streams.size());
    for (uint32_t t=0;t<opts.thread_per_compute;++t)
      for (uint32_t c=0;c<opts.coro_per_thread;++c) {
        auto id=stream_index(t,c,opts.coro_per_thread);
        prepared[id]=index_test::prepare_trace_generator(trace_root,opts.machine_id,t,c,
          opts.coro_per_thread,opts.key_mode,opts.fixed_key_size);
      }
  }
  five_index_window::PhaseGate gate(opts.thread_per_compute);
  using Clock=five_index_window::PhaseGate::Clock;
  Clock::time_point operation_begin{};
  std::vector<Clock::time_point> operation_ends(opts.thread_per_compute);
  std::exception_ptr creation_error;
  const auto phase_begin = std::chrono::steady_clock::now();
  const std::clock_t phase_cpu_begin = std::clock();
  try {
  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    workers.emplace_back([&, t]() {
      try {
        if (opts.cpu_start >= 0) {
          bind_core(opts.cpu_start + static_cast<int>(t) * opts.cpu_stride);
        }
        WorkerResult worker;
        worker.thread_id = t;
        const auto begin = std::chrono::steady_clock::now();

        std::vector<task<TraceReplayStats>> tasks;
        tasks.reserve(opts.coro_per_thread);
        for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
          const auto stream_id=stream_index(t,c,opts.coro_per_thread);
          auto& stream=streams[stream_id];
          if (e) {
            const uint64_t local_sources=streams.size();
            tasks.emplace_back(official_e::replay_dwtree(
                *stream.index,*stream.client->rdma_ctx(),*e,
                e->final_verify ? nullptr : prepared[stream_id].get(),
                opts.machine_id,t,c,opts.machine_id*local_sources+stream_id,
                opts.num_comp_node*local_sources));
            continue;
          }
          uint64_t skip=opts.skip_ops, limit=max_ops;
          if (opts.window_end) {
            const auto span=five_index_window::local({opts.window_begin,opts.window_end},
              stream_index(t,c,opts.coro_per_thread),streams.size());
            skip=span.begin;limit=span.end-span.begin;
          }
          tasks.emplace_back(index_test::replay_trace_task(
              *stream.index, trace_root, opts.machine_id, t, c,
              opts.coro_per_thread, opts.key_mode, opts.fixed_key_size,
              opts.fixed_value_len, opts.replay_progress_interval,
              /*execute_index_ops=*/true, index_test::TracePhaseStop::None,
              skip, limit,
              opts.query_verification, opts.verify_run_scans,
              opts.preload_trace ? prepared[stream_index(t,c,opts.coro_per_thread)].get() : nullptr, opts.exact_scan_records));
        }

        auto* driver_client =
            streams[stream_index(t, 0, opts.coro_per_thread)].client;
        auto pending=gather(std::move(tasks));
        if (opts.preload_trace && !gate.ready_and_wait()) return;
        auto results=driver_client->rdma_ctx()->client()->run(std::move(pending));
        operation_ends[t]=Clock::now();
        if (results.size() != opts.coro_per_thread) {
          throw std::runtime_error("Deft phase did not return every stream");
        }
        for (size_t c = 0; c < results.size(); ++c) {
          auto stats = results[c].result();
          stream_stats[stream_index(t, c, opts.coro_per_thread)] = stats;
          add_stats(worker.stats, stats);
          worker.loop_iops_sum += stats.loop_iops;
          worker.max_coro_loop_s = std::max(
              worker.max_coro_loop_s,
              static_cast<double>(stats.loop_ns) / 1e9);
        }

        const auto end = std::chrono::steady_clock::now();
        worker.elapsed_s = std::chrono::duration<double>(end - begin).count();
        phase.threads[t] = worker;
      } catch (...) {
        gate.abort();
        worker_errors[t] = std::current_exception();
        auto& failure_stream =
            streams[stream_index(t, 0, opts.coro_per_thread)];
        report_worker_failure(failure_stream, failure_context);
      }
    });
  }
  } catch (...) {creation_error=std::current_exception();gate.abort();}
  if (opts.preload_trace && !creation_error) operation_begin=gate.release_when_ready();
  for (auto& th : workers) th.join();
  if (creation_error) std::rethrow_exception(creation_error);
  for (const auto& error : worker_errors) {
    if (error) std::rethrow_exception(error);
  }
  for (size_t i=0;i<streams.size();++i)
    streams[i].client->rdma_ctx()->perf.Print(std::cout, "deft", phase_name, stream_stats[i].total_ops());
  phase.stream_completion_ops.resize(stream_stats.size());
  for (size_t stream_id = 0; stream_id < stream_stats.size(); ++stream_id) {
    phase.stream_completion_ops[stream_id] =
        stream_stats[stream_id].total_ops();
  }

  const auto phase_end = std::chrono::steady_clock::now();
  const std::clock_t phase_cpu_end = std::clock();
  phase.elapsed_s =
      std::chrono::duration<double>(phase_end - phase_begin).count();
  phase.cpu_s = static_cast<double>(phase_cpu_end - phase_cpu_begin) /
                static_cast<double>(CLOCKS_PER_SEC);
  for (const auto& worker : phase.threads) {
    add_stats(phase.total, worker.stats);
    phase.loop_iops_sum += worker.loop_iops_sum;
    phase.max_thread_loop_s =
        std::max(phase.max_thread_loop_s, worker.max_coro_loop_s);
  }
  if (opts.preload_trace) {
    const auto end=*std::max_element(operation_ends.begin(),operation_ends.end());
    const auto seconds=std::chrono::duration<double>(end-operation_begin).count();
    if (operation_begin==Clock::time_point{} || seconds<=0)
      throw std::runtime_error("Deft invalid operation timing");
    std::cout << "operation_timing phase=" << phase_name
              << " timed=" << !opts.query_verification << " dense_scan_oracle_records=" << opts.exact_scan_records
              << " ops=" << phase.total.total_ops()
              << " seconds=" << seconds << " ops_per_second=" << phase.total.total_ops()/seconds
              << " trace_io_in_timing=0 worker_launch_in_timing=0 inline_read_checks=" << opts.query_verification
              << " inline_scan_checks=" << opts.verify_run_scans << "\n";
  }
  return phase;
}

inline VerifyPhaseStats run_verify_phase(const std::string& phase_name,
                                  const Options& opts,
                                  const std::filesystem::path& trace_root,
                                  std::vector<DeftReplayStream>& streams,
                                  VerifyAccess access,
                                  uint64_t max_ops,
                                  const DeftWorkerFailureContext*
                                      failure_context = nullptr) {
  std::cout << "[DeftClient] Starting verify: " << phase_name << std::endl;
  VerifyPhaseStats phase;
  phase.threads.resize(opts.thread_per_compute);
  std::vector<std::thread> workers;
  workers.reserve(opts.thread_per_compute);
  std::vector<std::exception_ptr> worker_errors(opts.thread_per_compute);

  const auto phase_begin = std::chrono::steady_clock::now();
  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    workers.emplace_back([&, t]() {
      try {
        if (opts.cpu_start >= 0) {
          bind_core(opts.cpu_start + static_cast<int>(t) * opts.cpu_stride);
        }
        VerifyWorkerResult worker;
        worker.thread_id = t;
        const auto begin = std::chrono::steady_clock::now();

        std::vector<task<TraceVerifyStats>> tasks;
        tasks.reserve(opts.coro_per_thread);
        for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
          auto& stream = streams[stream_index(t, c, opts.coro_per_thread)];
          tasks.emplace_back(verify_deft_inserted_keys_task(
              *stream.index, trace_root, opts.machine_id, t, c,
              opts.coro_per_thread, opts.key_mode, opts.fixed_key_size,
              opts.fixed_value_len, opts.replay_progress_interval,
              opts.skip_ops, max_ops, access, use_inline_fixed_kv(opts)));
        }

        auto* driver_client =
            streams[stream_index(t, 0, opts.coro_per_thread)].client;
        auto results =
            driver_client->rdma_ctx()->client()->run(gather(std::move(tasks)));
        for (auto& result : results) {
          add_verify_stats(worker.stats, result.result());
        }

        const auto end = std::chrono::steady_clock::now();
        worker.elapsed_s = std::chrono::duration<double>(end - begin).count();
        phase.threads[t] = worker;
      } catch (...) {
        worker_errors[t] = std::current_exception();
        auto& failure_stream =
            streams[stream_index(t, 0, opts.coro_per_thread)];
        report_worker_failure(failure_stream, failure_context);
      }
    });
  }
  for (auto& th : workers) th.join();
  for (const auto& error : worker_errors) {
    if (error) std::rethrow_exception(error);
  }

  const auto phase_end = std::chrono::steady_clock::now();
  phase.elapsed_s =
      std::chrono::duration<double>(phase_end - phase_begin).count();
  for (const auto& worker : phase.threads) {
    add_verify_stats(phase.total, worker.stats);
  }
  return phase;
}

inline VerifyPhaseStats run_read_hit_verify_phase(
    const std::string& phase_name, const Options& opts,
    const std::filesystem::path& trace_root,
    std::vector<DeftReplayStream>& streams, uint64_t max_ops,
    const DeftWorkerFailureContext* failure_context = nullptr) {
  std::cout << "[DeftClient] Starting read-hit verify: " << phase_name
            << std::endl;
  VerifyPhaseStats phase;
  phase.threads.resize(opts.thread_per_compute);
  std::vector<std::thread> workers;
  workers.reserve(opts.thread_per_compute);
  std::vector<std::exception_ptr> worker_errors(opts.thread_per_compute);

  const auto phase_begin = std::chrono::steady_clock::now();
  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    workers.emplace_back([&, t]() {
      try {
        if (opts.cpu_start >= 0) {
          bind_core(opts.cpu_start + static_cast<int>(t) * opts.cpu_stride);
        }
        VerifyWorkerResult worker;
        worker.thread_id = t;
        const auto begin = std::chrono::steady_clock::now();

        std::vector<task<TraceVerifyStats>> tasks;
        tasks.reserve(opts.coro_per_thread);
        for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
          auto& stream = streams[stream_index(t, c, opts.coro_per_thread)];
          tasks.emplace_back(verify_deft_read_hits_task(
              *stream.index, trace_root, opts.machine_id, t, c,
              opts.coro_per_thread, opts.key_mode, opts.fixed_key_size,
              opts.replay_progress_interval, opts.skip_ops, max_ops));
        }

        auto* driver_client =
            streams[stream_index(t, 0, opts.coro_per_thread)].client;
        auto results =
            driver_client->rdma_ctx()->client()->run(gather(std::move(tasks)));
        for (auto& result : results) {
          add_verify_stats(worker.stats, result.result());
        }

        const auto end = std::chrono::steady_clock::now();
        worker.elapsed_s = std::chrono::duration<double>(end - begin).count();
        phase.threads[t] = worker;
      } catch (...) {
        worker_errors[t] = std::current_exception();
        auto& failure_stream =
            streams[stream_index(t, 0, opts.coro_per_thread)];
        report_worker_failure(failure_stream, failure_context);
      }
    });
  }
  for (auto& th : workers) th.join();
  for (const auto& error : worker_errors) {
    if (error) std::rethrow_exception(error);
  }

  const auto phase_end = std::chrono::steady_clock::now();
  phase.elapsed_s =
      std::chrono::duration<double>(phase_end - phase_begin).count();
  for (const auto& worker : phase.threads) {
    add_verify_stats(phase.total, worker.stats);
  }
  return phase;
}
}  // namespace dmindex::replay::deft_driver
