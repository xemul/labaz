/*
 * Copyright (C) 2026 The Labaz Authors
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <unordered_map>
#include <vector>

#include <boost/program_options.hpp>

#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>
#include <seastar/http/routes.hh>
#include <seastar/net/socket_defs.hh>
#include <seastar/util/noncopyable_function.hh>

namespace labaz {

using seastar::future;
using seastar::sstring;

/// A place in the request handling where a fault can be injected. A rule
/// names one; the fuzzer only acts on `request`.
enum class fault_point {
    request,            // every request, before the facade handles it
    s3_delete_key,      // a key of an S3 DeleteObjects request
    gcs_chunk,          // a chunk of a GCS resumable upload that carries data
    gcs_status,         // a GCS resumable upload status query ("bytes */*")
};

enum class fault_action {
    error,              // answer with an error instead of handling the request
    error_after,        // handle the request, then answer with an error
    delay,              // wait, then handle the request
    truncate,           // handle the request, and cut the object data it sends short
    unacknowledged,     // gcs_chunk: drop the chunk and answer that it was not persisted
    answer,             // gcs_status: report `held` bytes, whatever the upload holds
    ignore_range,       // handle the request as if it had no Range header
};

/// An error a fault answers with. The facade renders it in its own format.
class injected_error : public std::runtime_error {
    int _status;
    sstring _code;
    unsigned _variant;
    bool _in_200;
public:
    /// An empty `code` lets the facade pick one for the status: the usual
    /// one if `variant` is 0, else one of those clients retry that `variant`
    /// picks (S3 has many).
    /// `in_200` asks S3 to send the error in a 200 reply where S3 may.
    injected_error(int status, sstring code, unsigned variant, bool in_200, const sstring& message = {})
        : std::runtime_error(message.empty() ? "Injected fault" : message), _status(status), _code(std::move(code))
        , _variant(variant), _in_200(in_200) {}
    int status() const noexcept { return _status; }
    const sstring& code() const noexcept { return _code; }
    unsigned variant() const noexcept { return _variant; }
    bool in_200() const noexcept { return _in_200; }
};

/// A path parameter of the request, decoded, for a fault_target; empty if
/// the request has none, an empty or a malformed one, which the facade
/// reports itself.
sstring fault_param(const seastar::http::request& req, const sstring& name);

/// What a request, or a part of one, is about.
struct fault_target {
    sstring facade;
    sstring method;
    sstring bucket;
    sstring key;
    // Which of the query parameters the rules ask about the request has,
    // each both as "name" and as "name=value".
    std::vector<sstring> query;
    // gcs_chunk: the chunk's first byte.
    std::optional<uint64_t> offset;
    // For the fuzzer, which counts attempts of the same request: reads of
    // different ranges of one object are different requests.
    sstring url;
    sstring range;
    // Whether the fuzzer may fail it: not on a listener given with fuzz=off.
    bool fuzz = true;
    // Whether a client retrying it after its reply was lost gets what the
    // first attempt got, so that the fuzzer may take error-after on it.
    bool repeatable = true;
};

/// A fault to inject.
struct fault {
    fault_action action = fault_action::error;
    int status = 503;
    sstring code;
    sstring message;
    unsigned variant = 0;   // see injected_error
    bool in_200 = false;
    std::chrono::milliseconds delay{0};
    // Unset: anywhere in the data, as the fuzzer cuts.
    std::optional<uint64_t> truncate_at;
    // answer: the bytes to report. unacknowledged: the bytes to report
    // instead of what the upload holds.
    std::optional<uint64_t> held;

    injected_error error() const { return injected_error(status, code, variant, in_200, message); }
};

/// The fault injector, one instance per shard. Shard 0 holds the rules and
/// the fuzzer, so that a fault armed once is taken once whichever shard a
/// request arrives on; the other shards only know whether there is anything
/// to ask it for.
class fault_injector : public seastar::peering_sharded_service<fault_injector> {
public:
    struct rule {
        fault_point point = fault_point::request;
        std::optional<sstring> facade;
        std::optional<sstring> method;
        std::optional<sstring> bucket;
        std::optional<sstring> key;
        std::optional<sstring> query;
        std::optional<uint64_t> offset;
        fault what;
        // Times left to apply it; nullopt is forever.
        std::optional<uint64_t> remaining = 1;
        // Rules armed together that are replaced together (the S3 mock's
        // policies); empty for the others.
        sstring group;
    };

    struct fuzz_config {
        double probability = 0;
        uint64_t seed = 0;
        // A failing request fails between 1 and this many times in a row.
        unsigned max_per_request = 2;
        std::vector<fault_action> actions = {fault_action::error, fault_action::error_after,
                                             fault_action::delay, fault_action::truncate};
        std::chrono::milliseconds max_delay{1000};
        // Also fail with errors a client recovers from only by signing
        // again or with new credentials.
        bool auth = false;
    };

private:
    // Shard 0 only.
    std::vector<rule> _rules;
    fuzz_config _fuzz;
    std::mt19937_64 _rng;
    // Failures left for each request the fuzzer is failing.
    std::unordered_map<sstring, unsigned> _failing;
    std::unordered_map<int, uint64_t> _injected;    // by fault_action

    // Every shard: whether shard 0 has rules or fuzzes, and the query
    // parameters its rules ask about.
    bool _active = false;
    std::vector<sstring> _query_names;
    // The addresses of the listeners the fuzzer leaves alone.
    std::vector<seastar::socket_address> _unfuzzed;
    // Object data to cut short, armed by a truncate fault on this shard
    // for the object read it is about.
    // Keyed by the request, so a fault cuts only the reply to the request it
    // matched, and dropped once the handler returns, taken or not.
    std::unordered_map<const seastar::http::request*, std::optional<uint64_t>> _truncations;

    std::optional<fault> take_local(fault_point p, const fault_target& t);
    std::optional<fault> fuzz_local(const fault_target& t);
    // Tells every shard whether there is anything to ask shard 0 for.
    future<> publish();
    future<sstring> state_json();
    // Carries out a POST or DELETE of the control path.
    future<> control(std::string_view method, std::string_view body, std::optional<sstring> group);
    void count(fault_action a) { _injected[int(a)]++; }

public:
    explicit fault_injector(const boost::program_options::variables_map& opts);

    static void add_options(boost::program_options::options_description& opts);

    future<> start();

    /// What `req` is about, for take() and run().
    fault_target target(const seastar::http::request& req, sstring facade, sstring bucket, sstring key) const;

    /// Takes the fault, if any, that a rule or the fuzzer injects at `p`.
    future<std::optional<fault>> take(fault_point p, fault_target t);

    /// Handles the request with the faults injected at fault_point::request.
    future<std::unique_ptr<seastar::http::reply>> run(fault_target t, seastar::http::request& req,
            std::unique_ptr<seastar::http::reply> rep,
            seastar::noncopyable_function<future<std::unique_ptr<seastar::http::reply>>(
                    seastar::http::request&, std::unique_ptr<seastar::http::reply>)> func);

    /// How many of the `length` bytes of the object's data to send before
    /// cutting it short, if a fault asked for it and the cut falls inside the
    /// data. Called by the handler of `req` before it sets the body writer,
    /// as the fault is dropped when the handler returns.
    future<std::optional<uint64_t>> take_truncation(const seastar::http::request& req, uint64_t length);

    /// Replaces the rules of `group` with `rules`.
    future<> set_group(sstring group, std::vector<rule> rules);

    /// Installs the control path, /__labaz/faults, into a facade's routes.
    void set_routes(seastar::httpd::routes& r);

    /// Keeps the fuzzer off the requests that come in on `addr`.
    void dont_fuzz(seastar::socket_address addr) { _unfuzzed.push_back(addr); }

    future<> stop() { return seastar::make_ready_future(); }
};

} // namespace labaz
