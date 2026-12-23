#pragma once
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>
#include <utility>
namespace index_bench::diagnostic {
// Owns OS threads for one query Run. A dispatch returns only after every
// callback has completed. The submitted callback may borrow phase-local data.
class PersistentRunWorkers {
 using Job=std::function<void(uint32_t)>;
 std::mutex mutex_;std::condition_variable changed_,complete_;
 std::vector<std::thread> threads_;Job job_;
 uint64_t generation_=0;size_t arrived_=0,done_=0;bool stop_=false,busy_=false;
 std::exception_ptr failure_;
 void worker(uint32_t id){
  std::unique_lock lock(mutex_);++arrived_;complete_.notify_all();uint64_t seen=0;
  for(;;){
   changed_.wait(lock,[&]{return stop_||generation_!=seen;});if(stop_)return;
   seen=generation_;const Job*job=&job_;lock.unlock();std::exception_ptr error;
   try{(*job)(id);}catch(...){error=std::current_exception();}
   lock.lock();if(error&&!failure_)failure_=error;++done_;if(done_==threads_.size())complete_.notify_all();
  }
 }
 void close()noexcept{
  {std::lock_guard lock(mutex_);stop_=true;}changed_.notify_all();
  for(auto&t:threads_)if(t.joinable())t.join();
 }
public:
 explicit PersistentRunWorkers(uint32_t count){
  if(!count)throw std::invalid_argument("persistent worker count is zero");threads_.reserve(count);
  try{for(uint32_t i=0;i<count;++i)threads_.emplace_back([this,i]{worker(i);});}
  catch(...){close();throw;}
  std::unique_lock lock(mutex_);complete_.wait(lock,[&]{return arrived_==count;});
 }
 ~PersistentRunWorkers(){close();}
 PersistentRunWorkers(const PersistentRunWorkers&)=delete;
 PersistentRunWorkers&operator=(const PersistentRunWorkers&)=delete;
 template<class F>void run(F&&callback){
  std::unique_lock lock(mutex_);if(stop_||busy_)throw std::logic_error("persistent worker dispatch is stopped or reentrant");
  job_=Job(std::forward<F>(callback));failure_={};done_=0;busy_=true;++generation_;changed_.notify_all();
  complete_.wait(lock,[&]{return done_==threads_.size();});
  job_={};busy_=false;auto error=failure_;lock.unlock();if(error)std::rethrow_exception(error);
 }
 uint64_t dispatches()const noexcept{return generation_;}
 size_t size()const noexcept{return threads_.size();}
};
}
