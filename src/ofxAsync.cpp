#include "ofxAsync.h"
#include "ofAppRunner.h"

#include <thread>
std::vector<std::shared_ptr<ofxAsync::Worker>> ofxAsync::workers = {};
std::queue<ofxAsync::Task> ofxAsync::taskQueue = {};
std::map<int, std::shared_ptr<ofxAsync::TaskState>> ofxAsync::tasks = {};
std::map<int, std::weak_ptr<ofxAsync::Worker>> ofxAsync::runningWorkers = {};
std::mutex ofxAsync::queueMutex = {};
std::condition_variable ofxAsync::queueCv = {};
std::atomic<bool> ofxAsync::shuttingDown{false};
std::atomic<bool> ofxAsync::initialized{false};
std::atomic<int> ofxAsync::threadIdMax{0};
ofxAsync::AsyncExit ofxAsync::asyncExit = ofxAsync::AsyncExit();

void ofxAsync::Worker::threadedFunction()
{
    while (isThreadRunning())
    {
        Task task;
        std::shared_ptr<TaskState> state;
        {
            std::unique_lock<std::mutex> lock(queueMutex);
            queueCv.wait(lock,
                          []()
                          {
                              return shuttingDown.load() ||
                                     !taskQueue.empty();
                          });

            if (shuttingDown.load() && taskQueue.empty())
            {
                return;
            }

            task = std::move(taskQueue.front());
            taskQueue.pop();
            auto it = tasks.find(task.id);
            if (it != tasks.end())
            {
                state = it->second;
            }
        }

        if (!state)
        {
            continue;
        }

        {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            if (state->status == TaskStatus::Canceled)
            {
                state->cv.notify_all();
                continue;
            }
            state->status = TaskStatus::Running;
        }

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            runningWorkers[task.id] = shared_from_this();
        }

        if (task.usesArg && task.funcWithArg)
        {
            task.funcWithArg(this);
        }
        else if (task.func)
        {
            task.func();
        }

        if (task.onComplete)
        {
            task.onComplete();
        }

        {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            if (state->status != TaskStatus::Canceled)
            {
                state->status = TaskStatus::Finished;
            }
            state->cv.notify_all();
        }

        {
            std::lock_guard<std::mutex> lock(queueMutex);
            runningWorkers.erase(task.id);
        }
    }
}

void ofxAsync::ensureInitialized()
{
    if (initialized.load())
    {
        return;
    }
    init(0);
}

void ofxAsync::init(size_t thread_count)
{
    bool expected = false;
    if (!initialized.compare_exchange_strong(expected, true))
    {
        return;
    }

    shuttingDown.store(false);

    if (thread_count == 0)
    {
        unsigned int count = std::thread::hardware_concurrency();
        thread_count = count == 0 ? 1 : count;
    }

    workers.reserve(thread_count);
    for (size_t i = 0; i < thread_count; ++i)
    {
        auto worker = std::make_shared<Worker>();
        workers.push_back(worker);
        worker->startThread();
    }
    
    loopListener = ofGetMainLoop()->loopEvent.newListener([]()
    {
        update();
    });
}

void ofxAsync::removeQueuedTask(int threadId)
{
    std::queue<Task> remaining;
    while (!taskQueue.empty())
    {
        Task task = std::move(taskQueue.front());
        taskQueue.pop();
        if (task.id != threadId)
        {
            remaining.push(std::move(task));
        }
    }
    taskQueue = std::move(remaining);
}

int ofxAsync::run(std::function<void()> func)
{
    return run(std::move(func), nullptr);
}

int ofxAsync::run(std::function<void()> func, std::function<void()> on_complete)
{
    ensureInitialized();

    int runner_id = ++threadIdMax;
    Task task;
    task.id = runner_id;
    task.usesArg = false;
    task.func = std::move(func);
    task.onComplete = std::move(on_complete);

    auto state = std::make_shared<TaskState>();
    {
        std::lock_guard<std::mutex> lock(queueMutex);
        tasks[runner_id] = state;
        taskQueue.push(std::move(task));
    }
    queueCv.notify_one();
    return runner_id;
}

int ofxAsync::run(std::function<void(ofThread*)> func)
{
    return run(std::move(func), nullptr);
}

int ofxAsync::run(std::function<void(ofThread*)> func,
                  std::function<void()> on_complete)
{
    ensureInitialized();

    int runner_id = ++threadIdMax;
    Task task;
    task.id = runner_id;
    task.usesArg = true;
    task.funcWithArg = std::move(func);
    task.onComplete = std::move(on_complete);

    auto state = std::make_shared<TaskState>();
    {
        std::lock_guard<std::mutex> lock(queueMutex);
        tasks[runner_id] = state;
        taskQueue.push(std::move(task));
    }
    queueCv.notify_one();
    return runner_id;
}

void ofxAsync::update()
{
    std::lock_guard<std::mutex> lock(queueMutex);
    for (auto it = tasks.begin(); it != tasks.end();)
    {
        auto state = it->second;
        bool remove = false;
        if (state)
        {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            remove = state->status == TaskStatus::Finished ||
                     state->status == TaskStatus::Canceled;
        }
        if (remove)
        {
            runningWorkers.erase(it->first);
            it = tasks.erase(it);
        }
        else
        {
            ++it;
        }
    }
}

bool ofxAsync::exists(int threadId)
{
    std::lock_guard<std::mutex> lock(queueMutex);
    auto it = tasks.find(threadId);
    if (it == tasks.end() || !it->second)
    {
        return false;
    }
    std::lock_guard<std::mutex> state_lock(it->second->mutex);
    return it->second->status == TaskStatus::Queued ||
           it->second->status == TaskStatus::Running;
}

bool ofxAsync::isRunning(int threadId)
{
    std::lock_guard<std::mutex> lock(queueMutex);
    auto it = tasks.find(threadId);
    if (it == tasks.end() || !it->second)
    {
        return false;
    }
    std::lock_guard<std::mutex> state_lock(it->second->mutex);
    return it->second->status == TaskStatus::Running;
}

void ofxAsync::stop(int threadId, bool wait_until_stop)
{
    std::shared_ptr<TaskState> state;
    {
        std::lock_guard<std::mutex> lock(queueMutex);
        auto it = tasks.find(threadId);
        if (it == tasks.end())
        {
            return;
        }
        state = it->second;
        if (state)
        {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            if (state->status == TaskStatus::Queued)
            {
                state->status = TaskStatus::Canceled;
                state->cv.notify_all();
                removeQueuedTask(threadId);
            }
        }
    }

    if (wait_until_stop)
    {
        waitFor(threadId);
    }
}

void ofxAsync::stopAll(bool wait_until_stop)
{
    if (!initialized.load())
    {
        return;
    }

    {
        std::lock_guard<std::mutex> lock(queueMutex);
        shuttingDown.store(true);
        while (!taskQueue.empty())
        {
            Task task = std::move(taskQueue.front());
            taskQueue.pop();
            auto it = tasks.find(task.id);
            if (it != tasks.end() && it->second)
            {
                std::lock_guard<std::mutex> state_lock(it->second->mutex);
                it->second->status = TaskStatus::Canceled;
                it->second->cv.notify_all();
            }
        }
    }
    queueCv.notify_all();

    for (auto& worker : workers)
    {
        if (worker && worker->isThreadRunning())
        {
            worker->stopThread();
            if (wait_until_stop)
            {
                worker->waitForThread(false);
            }
        }
    }

    if (wait_until_stop)
    {
        std::lock_guard<std::mutex> lock(queueMutex);
        workers.clear();
        runningWorkers.clear();
        tasks.clear();
        initialized.store(false);
        shuttingDown.store(false);
    }
}

void ofxAsync::waitFor(int threadId)
{
    std::shared_ptr<TaskState> state;
    {
        std::lock_guard<std::mutex> lock(queueMutex);
        auto it = tasks.find(threadId);
        if (it == tasks.end())
        {
            return;
        }
        state = it->second;
    }

    if (!state)
    {
        return;
    }

    std::unique_lock<std::mutex> state_lock(state->mutex);
    state->cv.wait(state_lock,
                   [&state]()
                   {
                       return state->status == TaskStatus::Finished ||
                              state->status == TaskStatus::Canceled;
                   });
}

void ofxAsync::waitForAll()
{
    std::vector<std::shared_ptr<TaskState>> states;
    {
        std::lock_guard<std::mutex> lock(queueMutex);
        states.reserve(tasks.size());
        for (const auto& item : tasks)
        {
            if (item.second)
            {
                states.push_back(item.second);
            }
        }
    }

    for (auto& state : states)
    {
        std::unique_lock<std::mutex> state_lock(state->mutex);
        state->cv.wait(state_lock,
                       [&state]()
                       {
                           return state->status == TaskStatus::Finished ||
                                  state->status == TaskStatus::Canceled;
                       });
    }
}

std::optional<std::shared_ptr<ofThread>> ofxAsync::getThread(int threadId)
{
    std::lock_guard<std::mutex> lock(queueMutex);
    auto it = runningWorkers.find(threadId);
    if (it == runningWorkers.end())
    {
        return std::nullopt;
    }
    auto worker = it->second.lock();
    if (!worker)
    {
        return std::nullopt;
    }
    return worker;
}
