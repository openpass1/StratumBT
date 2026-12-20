// Synchronous, exception-contained ABI for the Rust adapter in ffi.rs.
// The session has no filesystem backend. Its paths are opaque registration
// keys, never user-supplied filenames.
#include "disk.hpp"

#include <libtorrent/add_torrent_params.hpp>
#include <libtorrent/address.hpp>
#include <libtorrent/download_priority.hpp>
#include <libtorrent/ip_filter.hpp>
#include <libtorrent/peer_class.hpp>
#include <libtorrent/peer_info.hpp>
#include <libtorrent/session.hpp>
#include <libtorrent/session_params.hpp>
#include <libtorrent/settings_pack.hpp>
#include <libtorrent/torrent_flags.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/torrent_status.hpp>
#include <libtorrent/version.hpp>

#include <algorithm>
#include <array>
#include <cstring>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

// Keep these in sync with ffi.rs. No C++ ownership crosses the ABI except
// for the two opaque handles returned by open and add.
struct File {
    std::uint32_t index;
    std::uint32_t selected;
    std::uint64_t size;
};

struct Endpoint {
    std::uint8_t ip[16];
    std::uint16_t port;
    std::uint16_t family;
    std::uint32_t scope;
};

struct Metadata {
    char const* metadata;
    std::size_t length;
    std::uint8_t const* hash;
    File const* files;
    std::size_t num_files;
};

struct Request {
    Metadata info;
    Endpoint const* peers;
    std::size_t num_peers;
    shardis::DiskCallbacks callbacks;
};

struct Shape {
    std::size_t num_files;
    std::size_t num_pieces;
};

struct Stats {
    std::uint64_t downloaded;
    std::uint64_t uploaded;
    std::int32_t down;
    std::int32_t up;
    std::int32_t seeds;
    std::int32_t peers;
    std::int32_t complete;
    std::int32_t incomplete;
    std::int32_t discovered;
    std::uint8_t checking;
    std::uint8_t paused;
    std::uint8_t finished;
};

using PeerCallback = int (*)(void*, char const*, std::size_t, char const*,
                              std::size_t, std::uint64_t, std::uint64_t);

struct Error {
    char message[512];
};

template<typename F>
int protect(Error* err, F&& f) noexcept {
    try {
        f();
        return 0;
    } catch (std::exception const& e) {
        auto const count = (std::min)(std::strlen(e.what()), sizeof(err->message) - 1);
        std::memcpy(err->message, e.what(), count);
        err->message[count] = 0;
    } catch (...) {
        constexpr char msg[] = "unknown native exception";
        std::memcpy(err->message, msg, sizeof(msg));
    }
    return -1;
}

lt::session_params parameters(bool local, std::shared_ptr<shardis::Registry> const& registry) {
    using sp = lt::settings_pack;
    lt::session_params params;
    auto& p = params.settings;
    p.set_str(sp::user_agent, "Shardis/libtorrent-" LIBTORRENT_VERSION);
    p.set_str(sp::listen_interfaces, local ? "127.0.0.1:0" : "0.0.0.0:0,[::]:0");
    p.set_bool(sp::enable_dht, !local);
    p.set_bool(sp::enable_lsd, !local);
    p.set_bool(sp::enable_upnp, false);
    p.set_bool(sp::enable_natpmp, false);
    p.set_bool(sp::enable_incoming_utp, false);
    p.set_bool(sp::enable_outgoing_utp, false);
    p.set_int(sp::alert_mask, 0);
    // This is a per-torrent window. Hundreds of completed torrents can
    // undergo their initial check together, sharing the same disk worker.
    p.set_int(sp::checking_mem_usage, 16);
    if (local) {
        p.set_str(sp::outgoing_interfaces, "127.0.0.1");
        p.set_str(sp::dht_bootstrap_nodes, "");
        p.set_bool(sp::allow_multiple_connections_per_ip, true);
        p.set_int(sp::in_enc_policy, sp::pe_disabled);
        p.set_int(sp::out_enc_policy, sp::pe_disabled);
    }
    params.disk_io_constructor = [registry](lt::io_context& io,
            lt::settings_interface const& settings, lt::counters& counters) {
        return shardis::make_disk(io, settings, counters, registry);
    };
    return params;
}

struct Session {
    bool const loopback;
    std::shared_ptr<shardis::Registry> const registry = shardis::registry();
    lt::session engine;
    std::uint64_t next_id = 0;

    explicit Session(bool local)
        : loopback(local), engine(parameters(local, registry)) {
        // By default libtorrent exempts LAN and loopback addresses from its
        // rate settings. Put every endpoint in the same global rate class.
        auto const global = 1u << static_cast<unsigned>(lt::session::global_peer_class_id);
        lt::ip_filter classes;
        classes.add_rule(lt::address_v4::any(), lt::address_v4::broadcast(), global);
        classes.add_rule(lt::address_v6::any(),
                         lt::make_address_v6("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"), global);
        engine.set_peer_class_filter(classes);
    }

    void drain_alerts() {
        // add_torrent_alert is always posted, regardless of the alert mask.
        // Polling status is enough here, so don't retain discarded metadata.
        std::vector<lt::alert*> alerts;
        engine.pop_alerts(&alerts);
    }
};

struct Transfer {
    Session& owner;
    std::string const path;
    std::vector<lt::download_priority_t> const priorities;
    std::uint64_t const expected;
    lt::torrent_handle handle;
    std::vector<lt::tcp::endpoint> peers;

    Transfer(Session& s, lt::add_torrent_params const& p,
             std::uint64_t size, shardis::DiskCallbacks callbacks)
        : owner(s), path(p.save_path), priorities(p.file_priorities), expected(size) {
        shardis::register_storage(*owner.registry, path, callbacks);
    }

    ~Transfer() {
        // Also runs when add_torrent throws or registration succeeds but
        // libtorrent refuses a duplicate. Rust releases its context next.
        shardis::unregister_storage(*owner.registry, path);
    }
};

lt::tcp::endpoint endpoint(Endpoint const& input, bool local) {
    lt::address addr;
    if (input.family == 4) {
        lt::address_v4::bytes_type bytes{};
        std::copy_n(input.ip, bytes.size(), bytes.begin());
        addr = lt::address_v4(bytes);
    } else {
        lt::address_v6::bytes_type bytes{};
        std::copy_n(input.ip, bytes.size(), bytes.begin());
        addr = lt::address_v6(bytes, input.scope);
    }
    if (local && (!addr.is_v4() || !addr.is_loopback()))
        throw std::invalid_argument("loopback session only accepts local IPv4 peers");
    return {addr, input.port};
}

std::uint64_t prepare(Metadata const& request, lt::add_torrent_params& p, Shape& shape) {
    lt::load_torrent_limits limits;
    limits.max_buffer_size = 32 * 1024 * 1024;
    p.ti = std::make_shared<lt::torrent_info>(
        lt::span<char const>{request.metadata, static_cast<std::ptrdiff_t>(request.length)},
        limits, lt::from_span);
    auto const& hashes = p.ti->info_hashes();
    if (p.ti->priv() || !hashes.has_v1() || hashes.has_v2())
        throw std::invalid_argument("Поддерживаются только публичные раздачи BitTorrent v1");
    if (std::memcmp(hashes.v1.data(), request.hash, 20) != 0)
        throw std::invalid_argument("Не совпадает идентификатор раздачи");
    // On a short read disk.cpp returns a zero-initialized digest with EOF.
    // 2.0.x may still compare it in on_piece_hashed. Never let that sentinel
    // represent a verified piece.
    for (auto const id : p.ti->piece_range()) {
        if (p.ti->hash_for_piece(id).is_all_zeros())
            throw std::invalid_argument("В метаданных отсутствует хеш части");
    }

    // Both parsers must agree on every ordinary file, including skipped
    // files. Padding has no corresponding user file or Rust file handle.
    auto const& files = p.ti->files();
    shape.num_files = static_cast<std::size_t>(files.num_files());
    shape.num_pieces = static_cast<std::size_t>(p.ti->num_pieces());
    p.file_priorities.resize(shape.num_files, lt::dont_download);
    std::uint64_t size = 0;
    std::size_t i = 0;
    for (auto const id : files.file_range()) {
        if (files.file_flags(id) & lt::file_storage::flag_symlink)
            throw std::invalid_argument("Символические ссылки не поддерживаются");
        if (files.pad_file_at(id)) continue;
        if (i == request.num_files || request.files[i].index != static_cast<unsigned>(id)
                || request.files[i].size != static_cast<std::uint64_t>(files.file_size(id)))
            throw std::invalid_argument("Не совпадает порядок или размер файлов");
        if (request.files[i].selected) {
            p.file_priorities[static_cast<std::size_t>(static_cast<int>(id))] = lt::default_priority;
            size += request.files[i].size;
        }
        ++i;
    }
    if (i != request.num_files || i == 0)
        throw std::invalid_argument("Не совпадает количество файлов");
    return size;
}

std::unique_ptr<Transfer> add(Session& s, Request const& request, Shape& shape) {
    lt::add_torrent_params p;
    auto const size = prepare(request.info, p, shape);
    p.flags &= ~(lt::torrent_flags::auto_managed | lt::torrent_flags::paused);
    // The library performs the initial hash check, then pauses atomically
    // before contacting peers. Only the Shardis queue may resume it.
    p.flags |= lt::torrent_flags::stop_when_ready | lt::torrent_flags::duplicate_is_error
            | lt::torrent_flags::override_web_seeds;
    if (s.loopback)
        p.flags |= lt::torrent_flags::override_trackers | lt::torrent_flags::disable_pex
                | lt::torrent_flags::disable_dht | lt::torrent_flags::disable_lsd;
    p.save_path = (std::filesystem::current_path() /
                   ("shardis-storage-" + std::to_string(++s.next_id))).u8string();
    auto t = std::make_unique<Transfer>(s, p, size, request.callbacks);
    for (std::size_t n = 0; n < request.num_peers; ++n)
        t->peers.push_back(endpoint(request.peers[n], s.loopback));
    s.drain_alerts();
    t->handle = s.engine.add_torrent(std::move(p));
    return t;
}

bool checking(lt::torrent_status const& status) {
    return status.state == lt::torrent_status::checking_files
        || status.state == lt::torrent_status::checking_resume_data
        || bool(status.flags & lt::torrent_flags::stop_when_ready);
}

} // namespace

extern "C" {

char const* shardis_lt_version() noexcept { return lt::version(); }

int shardis_lt_validate(Metadata const* request, Error* err) noexcept {
    return protect(err, [&] {
        lt::add_torrent_params p;
        Shape shape{};
        prepare(*request, p, shape);
    });
}

int shardis_lt_open(int loopback, Session** result, Error* err) noexcept {
    return protect(err, [&] { *result = new Session(loopback != 0); });
}

void shardis_lt_close(Session* s) noexcept { delete s; }

std::uint16_t shardis_lt_port(Session* s) noexcept {
    try { return s->engine.listen_port(); } catch (...) { return 0; }
}

int shardis_lt_limits(Session* s, int download, int upload, Error* err) noexcept {
    return protect(err, [&] {
        lt::settings_pack p;
        p.set_int(lt::settings_pack::download_rate_limit, download);
        p.set_int(lt::settings_pack::upload_rate_limit, upload);
        s->engine.apply_settings(std::move(p));
    });
}

int shardis_lt_get_limits(Session* s, std::uint32_t* download, std::uint32_t* upload,
                          Error* err) noexcept {
    return protect(err, [&] {
        auto const limits = s->engine.get_peer_class(lt::session::global_peer_class_id);
        *download = static_cast<std::uint32_t>((std::max)(limits.download_limit, 0));
        *upload = static_cast<std::uint32_t>((std::max)(limits.upload_limit, 0));
    });
}

int shardis_lt_add(Session* s, Request const* request, Transfer** result,
                   Shape* shape, Error* err) noexcept {
    return protect(err, [&] { *result = add(*s, *request, *shape).release(); });
}

int shardis_lt_stop(Transfer* ptr, Error* err) noexcept {
    std::unique_ptr<Transfer> t(ptr);
    return protect(err, [&] {
        auto& s = t->owner;
        if (t->handle.is_valid()) {
            auto const hash = t->handle.info_hashes().v1;
            s.engine.remove_torrent(t->handle); // never delete user files
            // Wait for the session thread to process the removal before
            // revoking the disk registration or admitting another run.
            (void)s.engine.find_torrent(hash);
        }
        s.drain_alerts();
    });
}

int shardis_lt_resume(Transfer* t, Error* err) noexcept {
    return protect(err, [&] {
        auto const st = t->handle.status({});
        if (st.errc) throw lt::system_error(st.errc);
        if (checking(st)) throw std::logic_error("initial verification still in progress");
        t->handle.resume();
        for (auto const& peer : t->peers)
            t->handle.connect_peer(peer, {}, {});
        t->peers.clear();
    });
}

int shardis_lt_stats(Transfer* t, Stats* out, std::uint64_t* progress,
                     std::size_t count, Error* err) noexcept {
    return protect(err, [&] {
        auto const st = t->handle.status({});
        if (st.errc) throw lt::system_error(st.errc);
        if (st.flags & lt::torrent_flags::upload_mode)
            throw std::runtime_error("torrent entered upload-only mode after a storage error");
        auto const bytes = t->handle.file_progress(lt::torrent_handle::piece_granularity);
        if (bytes.size() != count || count != t->priorities.size())
            throw std::logic_error("unexpected file count in progress report");
        std::uint64_t sum = 0;
        for (std::size_t i = 0; i != count; ++i) {
            progress[i] = static_cast<std::uint64_t>(bytes[i]);
            if (t->priorities[i] != lt::dont_download) sum += progress[i];
        }
        out->downloaded = sum;
        out->uploaded = static_cast<std::uint64_t>(st.total_payload_upload);
        out->down = st.download_payload_rate;
        out->up = st.upload_payload_rate;
        out->seeds = (std::min)(st.num_seeds, st.num_peers);
        out->peers = st.num_peers - out->seeds;
        out->complete = st.num_complete;
        out->incomplete = st.num_incomplete;
        out->discovered = st.list_peers;
        out->checking = checking(st);
        out->paused = bool(st.flags & lt::torrent_flags::paused);
        out->finished = !out->checking && st.is_finished && sum == t->expected;
    });
}

int shardis_lt_pieces(Transfer* t, std::uint8_t* result,
                      std::size_t count, Error* err) noexcept {
    return protect(err, [&] {
        auto const st = t->handle.status(lt::torrent_handle::query_pieces);
        if (static_cast<std::size_t>(st.pieces.size()) != count)
            throw std::logic_error("unexpected number of pieces");
        for (auto const id : st.pieces.range())
            result[static_cast<int>(id)] = st.pieces[id];
    });
}

int shardis_lt_peers(Transfer* t, void* context, PeerCallback append, Error* err) noexcept {
    return protect(err, [&] {
        std::vector<lt::peer_info> peers;
        t->handle.get_peer_info(peers);
        for (auto const& peer : peers) {
            if (peer.flags & (lt::peer_info::connecting | lt::peer_info::handshake)) continue;
            auto const host = peer.ip.address().to_string();
            auto const addr = (peer.ip.address().is_v6() ? "[" + host + "]" : host)
                                  + ":" + std::to_string(peer.ip.port());
            if (append(context, addr.data(), addr.size(), peer.client.data(), peer.client.size(),
                       peer.total_download, peer.total_upload) != 0)
                throw std::runtime_error("failed to report peer");
        }
    });
}
} // extern "C"
