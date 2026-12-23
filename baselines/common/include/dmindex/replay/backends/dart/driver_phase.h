#include "dmindex/benchmark/phase_gate.h"
#pragma once
#include "dmindex/replay/backends/dart/driver_stats.h"
#include "dmindex/replay/backends/dwtree/trace_adapter.h"
#include "dmindex/replay/backends/dwtree/official_e_replay.h"
#include "util.h"
#include "dmindex/replay/worker_observation.h"
#include <chrono>
#include <ctime>
#include <exception>
#include <iostream>
#include <sched.h>
#include <thread>
namespace dmindex::replay::dart_driver {
using index_bench::dart::DartOptions;
using dmindex::runtime::dart_driver::DartWorkerFailureContext;
using dmindex::runtime::dart_driver::report_worker_failure;
inline uint64_t parse_stream_index(uint32_t thread_id, uint32_t coro_id,
                            uint32_t coro_per_thread) {
  return static_cast<uint64_t>(thread_id) * coro_per_thread + coro_id;
}

inline ReplayPhaseStats run_trace_phase(
    const std::string& phase_name, const DartOptions& opts,
    const std::string& trace_root, std::vector<DartReplayStream>& streams,
    const std::vector<uint64_t>& skip_ops_per_stream,
    const std::vector<uint64_t>& max_ops_per_stream,
    const DartWorkerFailureContext* failure_context = nullptr,
    const official_e::DwtreeRun* e = nullptr) {
  std::cout << "[DartClient] Starting phase: " << phase_name << std::endl;

  const auto perf_config = dmindex::perf::Config::FromEnvironment();
  for (size_t i=0;i<streams.size();++i) {
    auto*ctx=streams[i].client->rdma_ctx();
    ctx->perf.Configure(perf_config, (uint64_t(opts.machine_id)<<40) | i);
    ctx->configure_observation(perf_config,dmindex::perf::source_id(
        opts.machine_id,i/opts.coro_per_thread,i%opts.coro_per_thread));
  }
  ReplayPhaseStats phase;
  phase.threads.resize(opts.thread_per_compute);
  std::vector<std::thread> workers;
  workers.reserve(opts.thread_per_compute);
  std::vector<std::exception_ptr> worker_errors(opts.thread_per_compute);
  std::vector<TraceReplayStats> stream_stats(streams.size());
  using WorkerProbe=dmindex::replay::observation::WorkerProbe;
  std::vector<std::unique_ptr<WorkerProbe>> worker_observations(opts.thread_per_compute);
  uint64_t frequency_every=0;
  if(const char*p=std::getenv("DMINDEX_DART_CPU_FREQ_SAMPLE_OPS")){
    std::string v(p);size_t used=0;frequency_every=std::stoull(v,&used);
    if(v.empty()||v[0]=='-'||used!=v.size()||(frequency_every&&(frequency_every&(frequency_every-1))))throw std::runtime_error("DART frequency interval");
  }
  const bool observe_workers=frequency_every&&!opts.query_verification&&phase_name.starts_with("run-scan-l");

  std::vector<std::unique_ptr<ycsb_trace::TraceGenerator>> prepared;
  if (opts.preload_trace && !(e && e->final_verify)) {
    prepared.resize(streams.size());
    for (uint32_t t=0;t<opts.thread_per_compute;++t)
      for (uint32_t c=0;c<opts.coro_per_thread;++c) {
        auto id=parse_stream_index(t,c,opts.coro_per_thread);
        prepared[id]=index_test::prepare_trace_generator(trace_root,opts.machine_id,t,c,
          opts.coro_per_thread,static_cast<ycsb_trace::KeyMode>(opts.key_mode),opts.fixed_key_size);
      }
  }
  five_index_window::PhaseGate gate(opts.thread_per_compute);
  using Clock=five_index_window::PhaseGate::Clock;
  Clock::time_point operation_begin{};
  std::vector<Clock::time_point> operation_ends(opts.thread_per_compute);
  std::exception_ptr creation_error;
  const DartRuntimeStats runtime_before = collect_runtime_stats(streams);
  const std::clock_t phase_cpu_begin = std::clock();
  const auto phase_begin = std::chrono::steady_clock::now();
  try {
  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    workers.emplace_back([&, t]() {
      try {
        WorkerResult worker;
        worker.thread_id = t;
        if (opts.cpu_start >= 0) {
          bind_core(opts.cpu_start + static_cast<int>(t) * opts.cpu_stride);
        }
        worker.cpu_id = ::sched_getcpu();
        const int32_t expected_cpu =
            opts.cpu_start < 0
                ? -1
                : opts.cpu_start + static_cast<int>(t) * opts.cpu_stride;
        if (expected_cpu >= 0 && worker.cpu_id != expected_cpu) {
          throw std::runtime_error("DART worker CPU binding mismatch");
        }
        uint64_t expected_worker_ops=0;
        if(observe_workers){
          if(!opts.preload_trace)throw std::runtime_error("DART worker observation needs prepared traces");
          for(uint32_t c=0;c<opts.coro_per_thread;++c){
            auto id=parse_stream_index(t,c,opts.coro_per_thread);
            const auto total=prepared[id]->size();
            if(skip_ops_per_stream[id]>total)throw std::runtime_error("DART worker skip");
            const auto available=total-skip_ops_per_stream[id];
            expected_worker_ops+=max_ops_per_stream[id]?std::min<uint64_t>(available,max_ops_per_stream[id]):available;
          }
        }
        worker_observations[t]=std::make_unique<WorkerProbe>(observe_workers,expected_worker_ops,frequency_every);
        dmindex::replay::observation::WorkerBinding observation_binding(observe_workers?worker_observations[t].get():nullptr);
        const auto begin = std::chrono::steady_clock::now();

        std::vector<task<TraceReplayStats>> tasks;
        tasks.reserve(opts.coro_per_thread);
        for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
          const uint64_t stream_idx =
              parse_stream_index(t, c, opts.coro_per_thread);
          auto& stream = streams[stream_idx];
          if (e) {
            const uint64_t local_sources=streams.size();
            tasks.emplace_back(official_e::replay_dwtree(
                *stream.index,*stream.client->rdma_ctx(),*e,
                e->final_verify ? nullptr : prepared[stream_idx].get(),
                opts.machine_id,t,c,opts.machine_id*local_sources+stream_idx,
                opts.num_comp_node*local_sources));
            continue;
          }
          tasks.emplace_back(index_test::replay_trace_task(
              *stream.index, trace_root, opts.machine_id, t, c,
              opts.coro_per_thread,
              static_cast<ycsb_trace::KeyMode>(opts.key_mode),
              opts.fixed_key_size, opts.fixed_value_len,
              opts.replay_progress_interval,
              /*execute_index_ops=*/true,
              index_test::TracePhaseStop::None,
              skip_ops_per_stream[stream_idx], max_ops_per_stream[stream_idx],
              opts.check_reads, opts.check_scans,
              opts.preload_trace ? prepared[stream_idx].get() : nullptr, opts.exact_scan_records));
        }

        auto* driver_client =
            streams[parse_stream_index(t, 0, opts.coro_per_thread)].client;
        auto pending=gather(std::move(tasks));
        if (opts.preload_trace && !gate.ready_and_wait()) return;
        auto results=driver_client->rdma_ctx()->client()->run(std::move(pending));
        operation_ends[t]=Clock::now();
        if (results.size() != opts.coro_per_thread) {
          throw std::runtime_error("DART phase did not return every stream");
        }
        for (size_t c = 0; c < results.size(); ++c) {
          auto stats = results[c].result();
          stream_stats[parse_stream_index(t, c, opts.coro_per_thread)] = stats;
          accumulate_stats(worker.stats, stats);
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
            streams[parse_stream_index(t, 0, opts.coro_per_thread)];
        report_worker_failure(failure_stream, failure_context);
      }
    });
  }
  } catch (...) { creation_error=std::current_exception();gate.abort(); }
  if (opts.preload_trace && !creation_error) operation_begin=gate.release_when_ready();
  for (auto& th : workers) th.join();
  if (creation_error) std::rethrow_exception(creation_error);
  for (const auto& error : worker_errors) {
    if (error) {
      std::rethrow_exception(error);
    }
  }
  for(uint32_t t=0;t<opts.thread_per_compute;++t)if(worker_observations[t])worker_observations[t]->print(std::cout,phase_name,opts.machine_id,t);
  dmindex::rdma_observation::Counters transport_total;
  for (size_t i=0;i<streams.size();++i) {
    auto*ctx=streams[i].client->rdma_ctx();
    ctx->perf.Print(std::cout, "dart", phase_name, stream_stats[i].total_ops());
    ctx->print_observation(std::cout,phase_name.c_str(),opts.machine_id,
        i/opts.coro_per_thread,i%opts.coro_per_thread,stream_stats[i].total_ops());
    transport_total+=ctx->observation.counts;
  }
  if(perf_config.enabled)
    dmindex::rdma_observation::print(std::cout,transport_total,
        phase_name.c_str(),opts.machine_id);
  phase.stream_completion_ops.resize(stream_stats.size());
  for (size_t stream_id = 0; stream_id < stream_stats.size(); ++stream_id) {
    phase.stream_completion_ops[stream_id] =
        stream_stats[stream_id].total_ops();
  }

  const auto phase_end = std::chrono::steady_clock::now();
  const std::clock_t phase_cpu_end = std::clock();
  const DartRuntimeStats runtime_after = collect_runtime_stats(streams);
  phase.runtime = sub_stats(runtime_after, runtime_before);
  phase.elapsed_s =
      std::chrono::duration<double>(phase_end - phase_begin).count();
  phase.cpu_s = static_cast<double>(phase_cpu_end - phase_cpu_begin) /
                static_cast<double>(CLOCKS_PER_SEC);
  for (const auto& worker : phase.threads) {
    accumulate_stats(phase.total, worker.stats);
    phase.loop_iops_sum += worker.loop_iops_sum;
    phase.max_thread_loop_s =
        std::max(phase.max_thread_loop_s, worker.max_coro_loop_s);
  }
  if (opts.preload_trace) {
    const auto end=*std::max_element(operation_ends.begin(),operation_ends.end());
    const auto seconds=std::chrono::duration<double>(end-operation_begin).count();
    if (operation_begin==Clock::time_point{} || seconds<=0)
      throw std::runtime_error("DART invalid operation timing");
    std::cout << "operation_timing phase=" << phase_name
              << " timed=" << !opts.query_verification << " dense_scan_oracle_records=" << opts.exact_scan_records
              << " ops=" << phase.total.total_ops()
              << " seconds=" << seconds << " ops_per_second=" << phase.total.total_ops()/seconds
              << " trace_io_in_timing=0 worker_launch_in_timing=0 inline_read_checks="
              << opts.check_reads << " inline_scan_checks=" << opts.check_scans << "\n";
  }
  return phase;
}

inline void accumulate_verify_stats(TraceVerifyStats& dst,
                             const TraceVerifyStats& src) {
  dst.checked_keys += src.checked_keys;
  dst.missing_keys += src.missing_keys;
  dst.value_mismatches += src.value_mismatches;
  dst.request_bytes += src.request_bytes;
  dst.response_bytes += src.response_bytes;
}

inline VerifyPhaseStats verify_load_phase(
    const DartOptions& opts, const std::string& trace_root,
    std::vector<DartReplayStream>& streams,
    const std::vector<uint64_t>& skip_ops_per_stream,
    const std::vector<uint64_t>& max_ops_per_stream,
    const DartWorkerFailureContext* failure_context = nullptr) {
  VerifyPhaseStats phase;
  std::vector<TraceVerifyStats> thread_stats(opts.thread_per_compute);
  std::vector<std::thread> workers;
  workers.reserve(opts.thread_per_compute);
  std::vector<std::exception_ptr> worker_errors(opts.thread_per_compute);
  const DartRuntimeStats runtime_before = collect_runtime_stats(streams);
  const auto begin = std::chrono::steady_clock::now();

  for (uint32_t t = 0; t < opts.thread_per_compute; ++t) {
    workers.emplace_back([&, t]() {
      try {
        if (opts.cpu_start >= 0) {
          bind_core(opts.cpu_start + static_cast<int>(t) * opts.cpu_stride);
        }
        std::vector<task<TraceVerifyStats>> tasks;
        tasks.reserve(opts.coro_per_thread);
        for (uint32_t c = 0; c < opts.coro_per_thread; ++c) {
          const uint64_t stream_idx =
              parse_stream_index(t, c, opts.coro_per_thread);
          auto& stream = streams[stream_idx];
          tasks.emplace_back(index_test::verify_inserted_keys_task(
              *stream.index, trace_root, opts.machine_id, t, c,
              opts.coro_per_thread,
              static_cast<ycsb_trace::KeyMode>(opts.key_mode),
              opts.fixed_key_size, opts.fixed_value_len,
              skip_ops_per_stream[stream_idx], max_ops_per_stream[stream_idx]));
        }

        auto* driver_client =
            streams[parse_stream_index(t, 0, opts.coro_per_thread)].client;
        auto results =
            driver_client->rdma_ctx()->client()->run(gather(std::move(tasks)));
        for (auto& result : results) {
          accumulate_verify_stats(thread_stats[t], result.result());
        }
      } catch (...) {
        worker_errors[t] = std::current_exception();
        auto& failure_stream =
            streams[parse_stream_index(t, 0, opts.coro_per_thread)];
        report_worker_failure(failure_stream, failure_context);
      }
    });
  }
  for (auto& worker : workers) worker.join();
  for (const auto& error : worker_errors) {
    if (error) {
      std::rethrow_exception(error);
    }
  }

  phase.elapsed_s = std::chrono::duration<double>(
                        std::chrono::steady_clock::now() - begin)
                        .count();
  phase.runtime =
      sub_stats(collect_runtime_stats(streams), runtime_before);
  for (const auto& stats : thread_stats) {
    accumulate_verify_stats(phase.total, stats);
  }
  return phase;
}
}  // namespace dmindex::replay::dart_driver
