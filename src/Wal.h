#pragma once
#include <atomic>
#include <expected>
#include <filesystem>
#include <stop_token>
#include <string_view>
#include <thread>

#include "StorageError.h"
namespace lsm {

/**
 * @brief Implementation for the Write-Ahead Log.
 *
 * Writes from users come here first, followed by the memtable.
 * Once a command is written to this log, it becomes durable. Upon a crash, the
 * memtable will load everything in this log.
 */
class Wal {
 public:
  explicit Wal(std::filesystem::path filename);
  ~Wal();

  /// Managing file handles, so no copies.
  Wal(const Wal&) = delete;
  Wal& operator=(const Wal&) = delete;

  /// Moving resources OK.
  Wal(Wal&& other) noexcept;
  Wal& operator=(Wal&& other) noexcept;

  /**
   * @brief Append a record to the log.
   *
   * Always written to the kernel. Flushes to disk immediately if sync is true,
   * otherwise synced asynchronously by the background fsync thread.
   */
  std::expected<void, StorageError> write(std::string_view key,
                                          std::string_view value,
                                          bool sync = false) const;

  /**
   * @brief Get the path to the WAL.
   * @return The path where the log is located
   */
  const std::filesystem::path& path() const { return path_; }

  /**
   * @brief Truncate the WAL to zero bytes.
   * @return void on success, StorageError on failure.
   */
  std::expected<void, StorageError> clear() const;

  /**
   * @brief fdatasync pending WAL bytes to disk.
   * @return void on success, StorageError on failure.
   */
  std::expected<void, StorageError> fsync() const;

 private:
  std::filesystem::path path_;
  int fd_{-1};
  mutable std::atomic<size_t> unsynced_{0};
  std::jthread fsync_thread;

  /**
   * @brief Opens the WAL file for writing.
   * @return void on success, StorageError on failure.
   */
  std::expected<void, StorageError> open_file();

  /**
   * @brief Closes the file descriptor if open.
   */
  void close_file();

  /**
   * @brief Function for the fsync thread.
   */
  void fsync_worker(std::stop_token);
};
}  // namespace lsm
