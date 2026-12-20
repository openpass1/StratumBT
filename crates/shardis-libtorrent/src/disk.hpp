#pragma once

#include <libtorrent/disk_interface.hpp>
#include <libtorrent/io_context.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace shardis {

// Exact file-relative I/O. 0 = success, 1 = short read, 2 = failure.
// The callbacks must not unwind, retain buffers, or re-enter the session.
struct DiskCallbacks {
    void const* context;
    int (*read)(void const*, std::uint32_t, std::uint64_t, std::uint8_t*, std::size_t);
    int (*write)(void const*, std::uint32_t, std::uint64_t, std::uint8_t const*, std::size_t);
};

struct Registry;
std::shared_ptr<Registry> registry();

// save_path is an opaque key. Its final component must be unique per start,
// including when the same info hash is restarted before old jobs drain.
void register_storage(Registry&, std::string const& save_path, DiskCallbacks);
// Waits for any current Rust call, then guarantees no more calls into context.
void unregister_storage(Registry&, std::string const& save_path) noexcept;

std::unique_ptr<libtorrent::disk_interface> make_disk(
    libtorrent::io_context&, libtorrent::settings_interface const&,
    libtorrent::counters&, std::shared_ptr<Registry>);

} // namespace shardis
