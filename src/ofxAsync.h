#pragma once

#include <optional>
#include <queue>
#include <condition_variable>
#include <atomic>
#include <mutex>
#include <vector>
#include <map>
#include "ofThread.h"
#include "ofEvent.h"

class ofxAsync {
private:
    class AsyncExit {
    public:
        AsyncExit(){}
        ~AsyncExit(){
            ofxAsync::stopAll();
        }
    };

    enum class TaskStatus {
        Queued,
        Running,
        Finished,
        Canceled
    };

    struct TaskState {
        std::mutex mutex;
        std::condition_variable cv;
        TaskStatus status = TaskStatus::Queued;
    };

    struct Task {
        int id = 0;
        bool usesArg = false;
        std::function<void()> func;
        std::function<void(ofThread*)> funcWithArg;
        std::function<void()> onComplete;
    };

    class Worker : public ofThread, public std::enable_shared_from_this<Worker> {
    public:
        void threadedFunction() override;
    };

    static std::vector<std::shared_ptr<Worker>> workers;
    static std::queue<Task> taskQueue;
    static std::map<int, std::shared_ptr<TaskState>> tasks;
    static std::map<int, std::weak_ptr<Worker>> runningWorkers;
    static std::mutex queueMutex;
    static std::condition_variable queueCv;
    static std::atomic<bool> shuttingDown;
    static std::atomic<bool> initialized;
    static std::atomic<int> threadIdMax;
    static AsyncExit asyncExit;
    inline static ofEventListener loopListener;

    static void ensureInitialized();
    static void removeQueuedTask(int threadId);

public:
    static void init(size_t thread_count = 0);
    static int run(std::function<void()> func);
    static int run(std::function<void()> func, std::function<void()> on_complete);
    static int run(std::function<void(ofThread*)> func);
    static int run(std::function<void(ofThread*)> func, std::function<void()> on_complete);
    static void update();
    static bool exists(int threadId);
    static bool isRunning(int threadId);
    static void stop(int threadId, bool wait_until_stop=true);
    static void stopAll(bool wait_until_stop=true);
    static void waitFor(int threadId);
    static void waitForAll();
    static std::optional<std::shared_ptr<ofThread>> getThread(int threadId);
};
