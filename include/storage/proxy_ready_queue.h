#pragma once
#include <atomic>
#include <coroutine>
#include <mutex>
#include <memory>
#include <vector>
#include <unordered_map>
namespace proxy_ready {
struct Queue {
 std::mutex mutex;std::vector<std::coroutine_handle<>> ready;
 std::atomic<bool> pending{false};
 void post(std::coroutine_handle<> h){std::lock_guard lock(mutex);ready.push_back(h);pending.store(true,std::memory_order_release);}
 void poll(){
  if(!pending.load(std::memory_order_acquire))return;
  std::vector<std::coroutine_handle<>> batch;
  {std::lock_guard lock(mutex);batch.swap(ready);pending.store(false,std::memory_order_release);}
  for(auto h:batch)h.resume();
 }
};
inline std::mutex queues_mutex;
inline std::unordered_map<void*,std::shared_ptr<Queue>> queues;
inline std::shared_ptr<Queue> for_worker(void* worker){
 std::lock_guard lock(queues_mutex);auto &q=queues[worker];if(!q)q=std::make_shared<Queue>();return q;
}
inline void poll(void* worker){
 thread_local void* last=nullptr;thread_local std::shared_ptr<Queue> q;
 if(last!=worker){q=for_worker(worker);last=worker;}
 q->poll();
}
}
