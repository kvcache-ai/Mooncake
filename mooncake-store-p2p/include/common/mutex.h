#ifndef THREAD_SAFETY_ANALYSIS_MUTEX_H
#define THREAD_SAFETY_ANALYSIS_MUTEX_H

#include <atomic>
#include <mutex>
#include <shared_mutex>

#if defined(__x86_64__)
#include <immintrin.h>
#define PAUSE() _mm_pause()
#elif defined(__aarch64__) || defined(__arm__)
#define PAUSE() __asm__ __volatile__("yield")
#else
#define PAUSE()
#endif

// Enable thread safety attributes only with clang.
// The attributes can be safely erased when compiling with other compilers.
#if defined(__clang__) && (!defined(SWIG))
#define THREAD_ANNOTATION_ATTRIBUTE__(x) __attribute__((x))
#else
#define THREAD_ANNOTATION_ATTRIBUTE__(x)  // no-op
#endif

#define CAPABILITY(x) THREAD_ANNOTATION_ATTRIBUTE__(capability(x))

#define SCOPED_CAPABILITY THREAD_ANNOTATION_ATTRIBUTE__(scoped_lockable)

#define GUARDED_BY(x) THREAD_ANNOTATION_ATTRIBUTE__(guarded_by(x))

#define PT_GUARDED_BY(x) THREAD_ANNOTATION_ATTRIBUTE__(pt_guarded_by(x))

#define ACQUIRED_BEFORE(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(acquired_before(__VA_ARGS__))

#define ACQUIRED_AFTER(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(acquired_after(__VA_ARGS__))

#define REQUIRES(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(requires_capability(__VA_ARGS__))

#define ACQUIRE(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(acquire_capability(__VA_ARGS__))

#define ACQUIRE_SHARED(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(acquire_shared_capability(__VA_ARGS__))

#define RELEASE(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(release_capability(__VA_ARGS__))

#define RELEASE_SHARED(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(release_shared_capability(__VA_ARGS__))

#define TRY_ACQUIRE(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(try_acquire_capability(__VA_ARGS__))

#define TRY_ACQUIRE_SHARED(...) \
    THREAD_ANNOTATION_ATTRIBUTE__(try_acquire_shared_capability(__VA_ARGS__))

#define EXCLUDES(...) THREAD_ANNOTATION_ATTRIBUTE__(locks_excluded(__VA_ARGS__))

#define ASSERT_CAPABILITY(x) THREAD_ANNOTATION_ATTRIBUTE__(assert_capability(x))

#define RETURN_CAPABILITY(x) THREAD_ANNOTATION_ATTRIBUTE__(lock_returned(x))

#define NO_THREAD_SAFETY_ANALYSIS \
    THREAD_ANNOTATION_ATTRIBUTE__(no_thread_safety_analysis)

#if defined(__x86_64__) || defined(__i386__)
#define MOONCAKE_CPU_RELAX() asm volatile("pause" ::: "memory")
#elif defined(__aarch64__)
#define MOONCAKE_CPU_RELAX() asm volatile("yield" ::: "memory")
#else
#include <thread>
#define MOONCAKE_CPU_RELAX() std::this_thread::yield()
#endif

// Simple mutex implementation using std::mutex for exclusive locking only.
class CAPABILITY("mutex") Mutex {
   private:
    std::mutex mutex_;

   public:
    // Acquire/lock this mutex exclusively.
    void lock() ACQUIRE() { mutex_.lock(); }

    // Release/unlock the mutex.
    void unlock() RELEASE() { mutex_.unlock(); }

    // Try to acquire the mutex. Returns true on success, and false on failure.
    bool try_lock() TRY_ACQUIRE(true) { return mutex_.try_lock(); }

    // For negative capabilities.
    const Mutex& operator!() const { return *this; }
};

// Simple shared_mutex implementation using std::shared_mutex for exclusive
// locking only.
class CAPABILITY("shared_mutex") SharedMutex {
   private:
    std::shared_mutex mutex_;

   public:
    // Acquire/lock this mutex exclusively.
    void lock() ACQUIRE() { mutex_.lock(); }

    // Acquire/lock this mutex shared.
    void lock_shared() ACQUIRE_SHARED() { mutex_.lock_shared(); }

    // Release/unlock the mutex.
    void unlock() RELEASE() { mutex_.unlock(); }

    // Release/unlock a shared mutex.
    void unlock_shared() RELEASE_SHARED() { mutex_.unlock_shared(); }

    // Try to acquire the mutex. Returns true on success, and false on failure.
    bool try_lock() TRY_ACQUIRE(true) { return mutex_.try_lock(); }

    // Try to acquire the mutex for read operations.
    bool try_lock_shared() TRY_ACQUIRE_SHARED(true) {
        return mutex_.try_lock_shared();
    }

    // For negative capabilities.
    const SharedMutex& operator!() const { return *this; }
};

// Simple spin lock implementation using std::atomic_flag for exclusive locking
// only.
class CAPABILITY("mutex") SpinLock {
   private:
    std::atomic_flag flag_ = ATOMIC_FLAG_INIT;

   public:
    // Acquire/lock the spinlock.
    void lock() ACQUIRE() {
        do {
            while (flag_.test(std::memory_order_relaxed)) {
                PAUSE();
            }
        } while (flag_.test_and_set(std::memory_order_acquire));
    }

    // Try to acquire the spinlock. Returns true on success, and false on
    // failure.
    bool try_lock() TRY_ACQUIRE(true) {
        return !flag_.test_and_set(std::memory_order_acquire);
    }

    // Release the spinlock.
    void unlock() RELEASE() { flag_.clear(std::memory_order_release); }

    // Check whether the spinlock is locked.
    bool is_locked() const { return flag_.test(std::memory_order_relaxed); }
};

// MutexLocker is an RAII class that acquires a mutex in its constructor, and
// releases it in its destructor.
class SCOPED_CAPABILITY MutexLocker {
   private:
    Mutex* mut_;
    bool locked_;

   public:
    // Acquire mu, implicitly acquire *this and associate it with mu.
    MutexLocker(Mutex* mu) ACQUIRE(mu) : mut_(mu), locked_(true) { mu->lock(); }

    // Constructor without immediate locking.
    MutexLocker(Mutex* mu, bool lock_now) : mut_(mu), locked_(false) {
        if (lock_now) {
            mut_->lock();
            locked_ = true;
        }
    }

    // Release *this and all associated mutexes, if they are still held.
    ~MutexLocker() RELEASE() {
        if (locked_) {
            mut_->unlock();
        }
    }

    // Acquire the mutex exclusively.
    void lock() ACQUIRE() {
        mut_->lock();
        locked_ = true;
    }

    // Try to acquire the mutex exclusively.
    bool try_lock() TRY_ACQUIRE(true) { return locked_ = mut_->try_lock(); }

    // Release the mutex.
    void unlock() RELEASE() {
        mut_->unlock();
        locked_ = false;
    }
};

// Tag types for selecting a constructor.
struct SharedLockTag {
} inline constexpr SHARED_LOCK = {};

// SharedMutexLocker is an RAII class that acquires a shared mutex in its
// constructor, and releases it in its destructor.
class SCOPED_CAPABILITY SharedMutexLocker {
   private:
    SharedMutex* mut_;
    bool is_exclusive_;  // true if holding the lock in exclusive mode
    bool locked_;

   public:
    // Constructor: Acquire the mutex in exclusive mode
    explicit SharedMutexLocker(SharedMutex* mu) ACQUIRE(mu)
        : mut_(mu), is_exclusive_(true), locked_(true) {
        if (mut_) {
            mut_->lock();
        }
    }

    // Constructor: Acquire the mutex in shared mode
    SharedMutexLocker(SharedMutex* mu, const SharedLockTag&) ACQUIRE_SHARED(mu)
        : mut_(mu), is_exclusive_(false), locked_(true) {
        if (mut_) {
            mut_->lock_shared();
        }
    }

    // Destructor: Automatically release the mutex
    ~SharedMutexLocker() RELEASE() {
        if (locked_ && mut_) {
            if (is_exclusive_) {
                mut_->unlock();
            } else {
                mut_->unlock_shared();
            }
        }
    }

    // Prevent copying and assignment
    SharedMutexLocker(const SharedMutexLocker&) = delete;
    SharedMutexLocker& operator=(const SharedMutexLocker&) = delete;

    // Acquire the mutex in exclusive mode
    void lock() ACQUIRE() {
        if (!mut_ || locked_) return;
        mut_->lock();
        is_exclusive_ = true;
        locked_ = true;
    }

    // Acquire the mutex in shared mode
    void lock_shared() ACQUIRE_SHARED() {
        if (!mut_ || locked_) return;
        mut_->lock_shared();
        is_exclusive_ = false;
        locked_ = true;
    }

    // Try to acquire the mutex in exclusive mode; returns true on success
    bool try_lock() TRY_ACQUIRE(true) {
        if (!mut_ || locked_) return false;
        locked_ = mut_->try_lock();
        if (locked_) is_exclusive_ = true;
        return locked_;
    }

    // Try to acquire the mutex in shared mode; returns true on success
    bool try_lock_shared() TRY_ACQUIRE_SHARED(true) {
        if (!mut_ || locked_) return false;
        locked_ = mut_->try_lock_shared();
        if (locked_) is_exclusive_ = false;
        return locked_;
    }

    // Release the mutex according to the current mode (exclusive or shared)
    void unlock() RELEASE() {
        if (!locked_ || !mut_) return;
        if (is_exclusive_) {
            mut_->unlock();
        } else {
            mut_->unlock_shared();
        }
        locked_ = false;
    }
};

class SCOPED_CAPABILITY SpinLocker {
   private:
    SpinLock* lock_;

   public:
    // Acquire lock.
    explicit SpinLocker(SpinLock* lock) ACQUIRE(lock) : lock_(lock) {
        lock->lock();
    }

    // Prevent copying and assignment
    SpinLocker(const SpinLocker&) = delete;
    SpinLocker& operator=(const SpinLocker&) = delete;

    // Release lock.
    ~SpinLocker() RELEASE() { lock_->unlock(); }
};

#endif  // THREAD_SAFETY_ANALYSIS_MUTEX_H
