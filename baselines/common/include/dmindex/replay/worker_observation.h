#pragma once
#include <chrono>
#include <cstdint>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <linux/perf_event.h>
#include <ostream>
#include <sched.h>
#include <stdexcept>
#include <string>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#include <vector>
namespace dmindex::replay::observation {
// Same per-thread cycles/ref-cycles sampling used by the ART diagnostic.
// Bound once to a pinned worker; no global counters and no per-query allocation.
struct WorkerProbe {
 struct Count {uint64_t value=0,enabled=0,running=0;};
 struct Sample {uint64_t begin_ns,end_ns,cycles,reference,completed;};
 bool enabled=false,started=false;int cycles=-1,reference=-1,cpu=-1;
 uint64_t expected=0,completed=0,every=8192,tid=0,begin_ns=0,end_ns=0,cpu_begin_ns=0,cpu_end_ns=0;
 uint64_t mark=0;Count last_cycles{},last_reference{};std::vector<Sample> samples;
 static uint64_t now(){return std::chrono::duration_cast<std::chrono::nanoseconds>(
   std::chrono::steady_clock::now().time_since_epoch()).count();}
 static uint64_t cpu_time(){timespec v{};if(clock_gettime(CLOCK_THREAD_CPUTIME_ID,&v))throw std::runtime_error("worker CPU clock");
   return uint64_t(v.tv_sec)*1000000000+v.tv_nsec;}
 static Count read(int fd){Count v{};if(::read(fd,&v,sizeof(v))!=sizeof(v))throw std::runtime_error("worker perf read");return v;}
 static uint64_t delta(Count a,Count b){
   if(b.running<=a.running||b.enabled<a.enabled||b.value<a.value)throw std::runtime_error("worker perf monotonic/multiplex");
   return uint64_t((long double)(b.value-a.value)*(b.enabled-a.enabled)/(b.running-a.running));
 }
 static int open(uint64_t config){
   perf_event_attr a{};a.size=sizeof(a);a.type=PERF_TYPE_HARDWARE;a.config=config;
   a.exclude_kernel=1;a.exclude_hv=1;a.read_format=PERF_FORMAT_TOTAL_TIME_ENABLED|PERF_FORMAT_TOTAL_TIME_RUNNING;
   int fd=int(::syscall(SYS_perf_event_open,&a,0,-1,-1,0));
   if(fd<0)throw std::runtime_error(std::string("worker perf open: ")+std::strerror(errno));return fd;
 }
 WorkerProbe(bool on,uint64_t count,uint64_t interval):enabled(on),expected(count),every(interval){
   if(!enabled)return;
   if(!expected||!every||(every&(every-1)))throw std::runtime_error("worker probe configuration");
   tid=::syscall(SYS_gettid);cpu=::sched_getcpu();samples.reserve(expected/every+2);
   cycles=open(PERF_COUNT_HW_CPU_CYCLES);
   try{reference=open(PERF_COUNT_HW_REF_CPU_CYCLES);}catch(...){::close(cycles);cycles=-1;throw;}
 }
 ~WorkerProbe(){if(cycles>=0)::close(cycles);if(reference>=0)::close(reference);}
 void before_scan(){if(!enabled||started)return;
   last_cycles=read(cycles);last_reference=read(reference);
   cpu_begin_ns=cpu_time();begin_ns=mark=now();started=true;
 }
 void complete_scan(){
   if(!enabled)return;
   if(!started||completed>=expected)throw std::runtime_error("worker completion count");
   ++completed;if(completed%every&&completed!=expected)return;
   auto c=read(cycles),r=read(reference);auto end=now();
   if(samples.size()==samples.capacity())throw std::runtime_error("worker probe unreserved allocation");
   samples.push_back({mark,end,delta(last_cycles,c),delta(last_reference,r),completed});
   last_cycles=c;last_reference=r;mark=end;
   if(completed==expected){end_ns=end;cpu_end_ns=cpu_time();}
 }
 void print(std::ostream&out,const std::string&phase,uint32_t cn,uint32_t worker)const{
   if(!enabled)return;
   if(completed!=expected||!started||samples.empty()||end_ns<=begin_ns)throw std::runtime_error("worker probe incomplete");
   out<<"dart_worker_window phase="<<phase<<" cn="<<cn<<" worker="<<worker<<" tid="<<tid<<" cpu="<<cpu
      <<" ops="<<completed<<" begin_ns="<<begin_ns<<" end_ns="<<end_ns
      <<" thread_cpu_ns="<<cpu_end_ns-cpu_begin_ns<<" sample_ops="<<every
      <<" scope=first_Scan_entry_to_last_Scan_exit\n";
   for(auto&s:samples)out<<"dart_worker_frequency phase="<<phase<<" cn="<<cn<<" worker="<<worker
      <<" cpu="<<cpu<<" begin_ns="<<s.begin_ns<<" end_ns="<<s.end_ns<<" cycles="<<s.cycles
      <<" reference="<<s.reference<<" completed="<<s.completed<<" sample_ops="<<every
      <<" scope=thread_user_cycles_over_ref_cycles\n";
 }
};
inline thread_local WorkerProbe* active_worker=nullptr;
struct WorkerBinding {WorkerProbe*previous;explicit WorkerBinding(WorkerProbe*p):previous(active_worker){active_worker=p;}
 ~WorkerBinding(){active_worker=previous;}};
struct ScanCompletion {
 WorkerProbe*probe=active_worker;int exceptions=std::uncaught_exceptions();
 ScanCompletion(){if(probe)probe->before_scan();}
 ~ScanCompletion() noexcept(false){if(probe&&exceptions==std::uncaught_exceptions())probe->complete_scan();}
};
} // namespace dmindex::replay::observation
