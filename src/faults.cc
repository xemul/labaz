/*
 * Copyright (C) 2026 The Labaz Authors
 * SPDX-License-Identifier: Apache-2.0
 */

#include "faults.hh"

#include <algorithm>
#include <array>
#include <limits>
#include <ranges>
#include <span>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/http/handlers.hh>
#include <seastar/util/log.hh>
#include <seastar/util/short_streams.hh>

namespace labaz {

using namespace seastar;
using reply = http::reply;
using request = http::request;
using status = reply::status_type;

static logger flog("faults");

namespace bpo = boost::program_options;

namespace {

class bad_control : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

template <typename E>
struct named {
    E value;
    std::string_view name;
};

constexpr std::array points = {
    named<fault_point>{fault_point::request, "request"},
    named<fault_point>{fault_point::s3_delete_key, "s3-delete-key"},
    named<fault_point>{fault_point::gcs_chunk, "gcs-chunk"},
    named<fault_point>{fault_point::gcs_status, "gcs-status"},
};

constexpr std::array actions = {
    named<fault_action>{fault_action::error, "error"},
    named<fault_action>{fault_action::error_after, "error-after"},
    named<fault_action>{fault_action::delay, "delay"},
    named<fault_action>{fault_action::truncate, "truncate"},
    named<fault_action>{fault_action::unacknowledged, "unacknowledged"},
    named<fault_action>{fault_action::answer, "answer"},
    named<fault_action>{fault_action::ignore_range, "ignore-range"},
};

template <typename E, size_t N>
std::string_view name_of(const std::array<named<E>, N>& names, E v) {
    return std::ranges::find(names, v, &named<E>::value)->name;
}

template <typename E, size_t N>
E parse_name(const std::array<named<E>, N>& names, std::string_view what, std::string_view s) {
    auto it = std::ranges::find(names, s, &named<E>::name);
    if (it == names.end()) {
        throw bad_control(fmt::format("unknown {} '{}'; known are {}", what, s,
                                      fmt::join(names | std::views::transform(&named<E>::name), ", ")));
    }
    return it->value;
}

// The actions a rule may take at each point.
bool allowed(fault_point p, fault_action a) {
    switch (p) {
    case fault_point::request:
        return a == fault_action::error || a == fault_action::error_after
            || a == fault_action::delay || a == fault_action::truncate || a == fault_action::ignore_range;
    case fault_point::s3_delete_key:
        return a == fault_action::error;
    case fault_point::gcs_chunk:
        return a == fault_action::error || a == fault_action::unacknowledged;
    case fault_point::gcs_status:
        return a == fault_action::answer;
    }
    return false;
}

bool reads(const sstring& method) {
    return method == "GET" || method == "HEAD";
}

// Statuses that clients retry, for the fuzzer: GCS documents these, while
// S3 sends no 408 or 429, so its clients need not retry them (boto3 does not
// retry 408).
constexpr std::array retryable_statuses = {408, 429, 500, 502, 503, 504};
constexpr std::array s3_retryable_statuses = {500, 502, 503, 504};

// What a service answers a request whose signature is too old or whose
// credentials expired, for the fuzzer's `auth`.
struct auth_error {
    int status;
    const char* code;
};
constexpr std::array s3_auth_errors = {
    auth_error{403, "RequestTimeTooSkewed"}, auth_error{400, "RequestExpired"},
    auth_error{400, "ExpiredToken"}, auth_error{400, "ExpiredTokenException"},
};
constexpr std::array gcs_auth_errors = {auth_error{401, "authError"}};

std::vector<fault_action> parse_actions(std::string_view list) {
    std::vector<fault_action> ret;
    for (auto part : std::views::split(list, ',')) {
        std::string_view s(part.begin(), part.end());
        auto a = parse_name(actions, "fuzz action", s);
        // A whole object instead of a range is not an error a client retries.
        if (!allowed(fault_point::request, a) || a == fault_action::ignore_range) {
            throw bad_control(fmt::format("the fuzzer cannot take action '{}'", s));
        }
        ret.push_back(a);
    }
    return ret;
}

//
// JSON
//

using json_writer = rapidjson::Writer<rapidjson::StringBuffer>;

void write_string(json_writer& w, std::string_view s) {
    w.String(s.data(), s.size());
}

void field(json_writer& w, const char* name, std::string_view value) {
    w.Key(name);
    write_string(w, value);
}

void optional_field(json_writer& w, const char* name, const std::optional<sstring>& v) {
    if (v) {
        field(w, name, *v);
    }
}

using json_value = rapidjson::Value;

// Reads the members of an object, refusing any it does not know: a
// misspelled one would otherwise arm a fault that never fires.
class object_reader {
    const json_value& _v;
    std::vector<std::string_view> _known;
    std::string_view _what;
public:
    object_reader(const json_value& v, std::string_view what) : _v(v), _what(what) {
        if (!v.IsObject()) {
            throw bad_control(fmt::format("{} must be an object", what));
        }
    }

    const json_value* get(std::string_view name) {
        _known.push_back(name);
        auto it = _v.FindMember(rapidjson::StringRef(name.data(), name.size()));
        return it == _v.MemberEnd() ? nullptr : &it->value;
    }

    std::optional<sstring> string(std::string_view name) {
        auto v = get(name);
        if (!v) {
            return std::nullopt;
        }
        if (!v->IsString()) {
            throw bad_control(fmt::format("{}.{} must be a string", _what, name));
        }
        return sstring(v->GetString(), v->GetStringLength());
    }

    std::optional<uint64_t> uint(std::string_view name) {
        auto v = get(name);
        if (!v) {
            return std::nullopt;
        }
        if (!v->IsUint64()) {
            throw bad_control(fmt::format("{}.{} must be a non-negative integer", _what, name));
        }
        return v->GetUint64();
    }

    std::optional<bool> boolean(std::string_view name) {
        auto v = get(name);
        if (!v) {
            return std::nullopt;
        }
        if (!v->IsBool()) {
            throw bad_control(fmt::format("{}.{} must be true or false", _what, name));
        }
        return v->GetBool();
    }

    void done() {
        for (auto& m : _v.GetObject()) {
            std::string_view name(m.name.GetString(), m.name.GetStringLength());
            if (std::ranges::find(_known, name) == _known.end()) {
                throw bad_control(fmt::format("unknown member '{}' in {}; known are {}", name, _what,
                                              fmt::join(_known, ", ")));
            }
        }
    }
};

// Longer is a hang rather than a delay: an hour is far past any client's
// timeout, and keeps the deadline of a sleep from overflowing.
static constexpr std::chrono::milliseconds longest_delay = std::chrono::hours(1);

fault_injector::rule parse_rule(const json_value& v) {
    object_reader r(v, "rule");
    fault_injector::rule ret;
    if (auto p = r.string("point")) {
        ret.point = parse_name(points, "point", *p);
    }
    ret.facade = r.string("facade");
    ret.method = r.string("method");
    ret.bucket = r.string("bucket");
    ret.key = r.string("key");
    ret.query = r.string("query");
    ret.offset = r.uint("offset");
    if (auto a = r.string("action")) {
        ret.what.action = parse_name(actions, "action", *a);
    } else if (ret.point == fault_point::gcs_status) {
        ret.what.action = fault_action::answer;
    }
    if (!allowed(ret.point, ret.what.action)) {
        throw bad_control(fmt::format("action '{}' cannot be taken at point '{}'",
                                      name_of(actions, ret.what.action), name_of(points, ret.point)));
    }
    if (ret.offset && ret.point != fault_point::gcs_chunk) {
        throw bad_control("only a gcs-chunk rule takes an offset");
    }
    if (ret.query && ret.point != fault_point::request) {
        throw bad_control("only a request rule takes a query");
    }
    if (ret.method && ret.point == fault_point::s3_delete_key) {
        throw bad_control("an s3-delete-key rule takes no method");
    }
    if (auto s = r.uint("status")) {
        if (*s < 100 || *s > 599) {
            throw bad_control(fmt::format("bad status {}", *s));
        }
        ret.what.status = *s;
    } else if (ret.point == fault_point::gcs_chunk) {
        ret.what.status = 400;
    }
    if (auto c = r.string("code")) {
        ret.what.code = *c;
    }
    if (auto m = r.string("message")) {
        ret.what.message = *m;
    }
    ret.what.in_200 = r.boolean("in_200").value_or(false);
    auto delay = r.uint("delay_ms").value_or(0);
    if (delay > uint64_t(longest_delay.count())) {
        throw bad_control(fmt::format("rule.delay_ms must be at most {}", longest_delay.count()));
    }
    ret.what.delay = std::chrono::milliseconds(delay);
    ret.what.truncate_at = r.uint("truncate_at").value_or(0);
    ret.what.held = r.uint("held");
    if (ret.what.action == fault_action::answer && !ret.what.held) {
        throw bad_control("an answer rule needs held");
    }
    if (auto c = r.get("count")) {
        if (c->IsNull()) {
            ret.remaining = std::nullopt;
        } else if (c->IsUint64() && c->GetUint64() > 0) {
            ret.remaining = c->GetUint64();
        } else {
            throw bad_control("rule.count must be a positive integer, or null for forever");
        }
    }
    if (auto g = r.string("group")) {
        if (g->empty()) {
            throw bad_control("rule.group must not be empty");
        }
        ret.group = *g;
    }
    r.done();
    return ret;
}

void parse_fuzz(const json_value& v, fault_injector::fuzz_config& cfg, bool& reseed) {
    object_reader r(v, "fuzz");
    if (auto p = r.get("probability")) {
        if (!p->IsNumber() || p->GetDouble() < 0 || p->GetDouble() > 1) {
            throw bad_control("fuzz.probability must be a number from 0 to 1");
        }
        cfg.probability = p->GetDouble();
    }
    if (auto s = r.uint("seed")) {
        cfg.seed = *s;
        reseed = true;
    }
    if (auto m = r.uint("max_per_request")) {
        if (*m == 0 || *m > std::numeric_limits<unsigned>::max()) {
            throw bad_control(fmt::format("fuzz.max_per_request must be from 1 to {}", std::numeric_limits<unsigned>::max()));
        }
        cfg.max_per_request = *m;
    }
    if (auto a = r.string("actions")) {
        cfg.actions = parse_actions(*a);
    }
    if (auto d = r.uint("max_delay_ms")) {
        if (*d > uint64_t(longest_delay.count())) {
            throw bad_control(fmt::format("fuzz.max_delay_ms must be at most {}", longest_delay.count()));
        }
        cfg.max_delay = std::chrono::milliseconds(*d);
    }
    if (auto a = r.boolean("auth")) {
        cfg.auth = *a;
    }
    r.done();
}

std::unique_ptr<reply> json_reply(std::unique_ptr<reply> rep, status st, sstring body) {
    rep->set_status(st);
    rep->write_body("json", std::move(body));
    return rep;
}

class control_handler final : public httpd::handler_base {
    std::function<future<std::unique_ptr<reply>>(request&, std::unique_ptr<reply>)> _func;
public:
    explicit control_handler(std::function<future<std::unique_ptr<reply>>(request&, std::unique_ptr<reply>)> func)
        : _func(std::move(func)) {}

    future<std::unique_ptr<reply>> handle(const sstring&, std::unique_ptr<request> req, std::unique_ptr<reply> rep) override {
        sstring error;
        try {
            co_return co_await _func(*req, std::move(rep));
        } catch (const bad_control& e) {
            error = e.what();
        }
        rapidjson::StringBuffer sb;
        json_writer w(sb);
        w.StartObject();
        field(w, "error", error);
        w.EndObject();
        co_return json_reply(std::make_unique<reply>(), status::bad_request, sstring(sb.GetString(), sb.GetSize()));
    }
};

} // anonymous namespace

//
// The injector
//

void fault_injector::add_options(bpo::options_description& opts) {
    opts.add_options()
        ("fault-fuzz-probability", bpo::value<double>()->default_value(0),
            "Probability that a request the fault fuzzer has not seen yet fails; 0 turns it off")
        ("fault-fuzz-seed", bpo::value<uint64_t>(), "Seed of the fault fuzzer (random by default, and logged)")
        ("fault-fuzz-max-per-request", bpo::value<unsigned>()->default_value(2),
            "A request the fuzzer fails fails between 1 and this many times in a row, then succeeds")
        ("fault-fuzz-actions", bpo::value<std::string>()->default_value("error,error-after,delay,truncate"),
            "What the fuzzer does to a request it fails, chosen at random among these")
        ("fault-fuzz-max-delay-ms", bpo::value<unsigned>()->default_value(1000),
            "The longest the fuzzer delays a request")
        ("fault-fuzz-auth", bpo::bool_switch(),
            "Let the fuzzer also fail requests as if their signature were too old or their credentials expired")
        ;
}

fault_injector::fault_injector(const bpo::variables_map& opts) {
    if (this_shard_id() != 0) {
        return;
    }
    _fuzz.probability = opts["fault-fuzz-probability"].as<double>();
    if (_fuzz.probability < 0 || _fuzz.probability > 1) {
        throw std::invalid_argument("--fault-fuzz-probability must be from 0 to 1");
    }
    _fuzz.seed = opts.contains("fault-fuzz-seed") ? opts["fault-fuzz-seed"].as<uint64_t>() : std::random_device()();
    _fuzz.max_per_request = opts["fault-fuzz-max-per-request"].as<unsigned>();
    if (!_fuzz.max_per_request) {
        throw std::invalid_argument("--fault-fuzz-max-per-request must be positive");
    }
    try {
        _fuzz.actions = parse_actions(opts["fault-fuzz-actions"].as<std::string>());
    } catch (const bad_control& e) {
        throw std::invalid_argument(fmt::format("--fault-fuzz-actions: {}", e.what()));
    }
    _fuzz.max_delay = std::chrono::milliseconds(opts["fault-fuzz-max-delay-ms"].as<unsigned>());
    if (_fuzz.max_delay > longest_delay) {
        throw std::invalid_argument(fmt::format("--fault-fuzz-max-delay-ms must be at most {}", longest_delay.count()));
    }
    _fuzz.auth = opts["fault-fuzz-auth"].as<bool>();
    _rng.seed(_fuzz.seed);
    if (_fuzz.probability > 0) {
        flog.info("Fuzzing with probability {} and seed {}", _fuzz.probability, _fuzz.seed);
    }
}

future<> fault_injector::start() {
    return publish();
}

future<> fault_injector::publish() {
    bool active = !_rules.empty() || _fuzz.probability > 0;
    std::vector<sstring> query_names;
    for (auto& r : _rules) {
        if (!r.query) {
            continue;
        }
        auto name = sstring(std::string_view(*r.query).substr(0, r.query->find('=')));
        if (std::ranges::find(query_names, name) == query_names.end()) {
            query_names.push_back(std::move(name));
        }
    }
    return container().invoke_on_all([active, query_names = std::move(query_names)] (fault_injector& f) {
        f._active = active;
        f._query_names = query_names;
    });
}

static bool matches(const fault_injector::rule& r, fault_point p, const fault_target& t) {
    return r.point == p
        && (!r.facade || *r.facade == t.facade)
        && (!r.method || *r.method == t.method)
        && (!r.bucket || *r.bucket == t.bucket)
        && (!r.key || *r.key == t.key)
        && (!r.query || std::ranges::find(t.query, *r.query) != t.query.end())
        && (!r.offset || r.offset == t.offset);
}

std::optional<fault> fault_injector::take_local(fault_point p, const fault_target& t) {
    for (auto it = _rules.begin(); it != _rules.end(); ++it) {
        if (!matches(*it, p, t)) {
            continue;
        }
        auto ret = it->what;
        if (it->remaining && !--*it->remaining) {
            _rules.erase(it);
        }
        // A truncation is counted once it cuts data, if it does.
        if (ret.action != fault_action::truncate) {
            count(ret.action);
        }
        flog.debug("{} {} {}/{}: injecting {} at {}", t.facade, t.method, t.bucket, t.key,
                   name_of(actions, ret.action), name_of(points, p));
        return ret;
    }
    if (p == fault_point::request) {
        return fuzz_local(t);
    }
    return std::nullopt;
}

std::optional<fault> fault_injector::fuzz_local(const fault_target& t) {
    if (_fuzz.probability <= 0 || !t.fuzz) {
        return std::nullopt;
    }
    std::vector<fault_action> can;
    for (auto a : _fuzz.actions) {
        // Failing a read after it ran changes nothing an error before it
        // would not, and only a read sends object data to cut short.
        if ((a == fault_action::error_after && (reads(t.method) || !t.repeatable))
                || (a == fault_action::truncate && t.method != "GET")) {
            continue;
        }
        can.push_back(a);
    }
    if (can.empty()) {
        return std::nullopt;
    }

    // The attempts of a request are told apart from other requests by
    // what they ask for, as a client retries a request unchanged.
    auto id = sstring(fmt::format("{} {} {} {}", t.facade, t.method, t.url, t.range));
    auto it = _failing.find(id);
    if (it == _failing.end()) {
        if (std::uniform_real_distribution<double>(0, 1)(_rng) >= _fuzz.probability) {
            return std::nullopt;
        }
        // Bounded, as a client may give up on a request before it succeeds.
        if (_failing.size() >= 10000) {
            _failing.erase(_failing.begin());
        }
        it = _failing.emplace(id, std::uniform_int_distribution<unsigned>(1, _fuzz.max_per_request)(_rng)).first;
    }
    if (!it->second) {
        // It failed as many times as it was going to: this attempt succeeds.
        _failing.erase(it);
        return std::nullopt;
    }
    it->second--;

    fault f;
    f.action = can[std::uniform_int_distribution<size_t>(0, can.size() - 1)(_rng)];
    auto pick_status = [this] (const auto& statuses) {
        return statuses[std::uniform_int_distribution<size_t>(0, statuses.size() - 1)(_rng)];
    };
    f.status = t.facade == "s3" ? pick_status(s3_retryable_statuses) : pick_status(retryable_statuses);
    // Any of the codes a facade has for it, rather than the usual one.
    f.variant = std::uniform_int_distribution<unsigned>(1)(_rng);
    f.in_200 = _rng() & 1;
    f.delay = std::chrono::milliseconds(std::uniform_int_distribution<int64_t>(0, _fuzz.max_delay.count())(_rng));
    f.truncate_at = std::nullopt;
    // Half the errors, when asked to. A service checks the signature before
    // it does anything, so such an error comes neither late nor in a 200.
    auto auth_errors = t.facade == "s3" ? std::span<const auth_error>(s3_auth_errors)
            : t.facade == "gcs" ? std::span<const auth_error>(gcs_auth_errors) : std::span<const auth_error>();
    if (_fuzz.auth && f.action == fault_action::error && !auth_errors.empty() && _rng() & 1) {
        auto& e = auth_errors[std::uniform_int_distribution<size_t>(0, auth_errors.size() - 1)(_rng)];
        f.status = e.status;
        f.code = e.code;
        f.variant = 0;
        f.in_200 = false;
    }
    if (f.action != fault_action::truncate) {
        count(f.action);
    }
    flog.debug("{} {} {}: fuzzing with {} {}{}{}", t.facade, t.method, t.url, name_of(actions, f.action), f.status,
               f.code.empty() ? "" : " ", f.code);
    return f;
}

future<std::optional<fault>> fault_injector::take(fault_point p, fault_target t) {
    if (!_active) {
        return make_ready_future<std::optional<fault>>();
    }
    return container().invoke_on(0, [p, t = std::move(t)] (fault_injector& f) {
        return f.take_local(p, t);
    });
}

future<std::unique_ptr<reply>> fault_injector::run(fault_target t, request& req, std::unique_ptr<reply> rep,
        noncopyable_function<future<std::unique_ptr<reply>>(request&, std::unique_ptr<reply>)> func) {
    auto f = co_await take(fault_point::request, std::move(t));
    if (!f) {
        co_return co_await func(req, std::move(rep));
    }
    switch (f->action) {
    case fault_action::delay:
        co_await sleep(f->delay);
        co_return co_await func(req, std::move(rep));
    case fault_action::error_after:
        // The reply is dropped, so the client is not told that it succeeded.
        co_await func(req, std::move(rep));
        throw f->error();
    case fault_action::ignore_range:
        req._headers.erase("Range");
        co_return co_await func(req, std::move(rep));
    case fault_action::truncate: {
        _truncations[&req] = f->truncate_at;
        std::exception_ptr ex;
        std::unique_ptr<reply> ret;
        try {
            ret = co_await func(req, std::move(rep));
        } catch (...) {
            ex = std::current_exception();
        }
        // A reply that carries no object data never took it.
        _truncations.erase(&req);
        if (ex) {
            std::rethrow_exception(ex);
        }
        co_return ret;
    }
    default:
        // A body left unread makes the server close the connection, and a
        // client still sending it sees the close rather than the error.
        co_await util::skip_entire_stream(*req.content_stream);
        throw f->error();
    }
}

future<std::optional<uint64_t>> fault_injector::take_truncation(const http::request& req, uint64_t length) {
    auto it = _truncations.find(&req);
    if (it == _truncations.end()) {
        return make_ready_future<std::optional<uint64_t>>();
    }
    auto at = it->second;
    _truncations.erase(it);
    return container().invoke_on(0, [at, length] (fault_injector& f) -> std::optional<uint64_t> {
        if (!length || (at && *at >= length)) {
            return std::nullopt;
        }
        f.count(fault_action::truncate);
        return at ? *at : std::uniform_int_distribution<uint64_t>(0, length - 1)(f._rng);
    });
}

future<> fault_injector::set_group(sstring group, std::vector<rule> rules) {
    return container().invoke_on(0, [group = std::move(group), rules = std::move(rules)] (fault_injector& f) mutable {
        std::erase_if(f._rules, [&] (const rule& r) { return r.group == group; });
        for (auto& r : rules) {
            r.group = group;
            f._rules.push_back(std::move(r));
        }
        return f.publish();
    });
}

future<sstring> fault_injector::state_json() {
    return container().invoke_on(0, [] (fault_injector& f) {
        rapidjson::StringBuffer sb;
        json_writer w(sb);
        w.StartObject();
        w.Key("rules");
        w.StartArray();
        for (auto& r : f._rules) {
            w.StartObject();
            field(w, "point", name_of(points, r.point));
            optional_field(w, "facade", r.facade);
            optional_field(w, "method", r.method);
            optional_field(w, "bucket", r.bucket);
            optional_field(w, "key", r.key);
            optional_field(w, "query", r.query);
            if (r.offset) {
                w.Key("offset"); w.Uint64(*r.offset);
            }
            field(w, "action", name_of(actions, r.what.action));
            w.Key("status"); w.Int(r.what.status);
            field(w, "code", r.what.code);
            if (!r.what.message.empty()) {
                field(w, "message", r.what.message);
            }
            w.Key("remaining");
            if (r.remaining) {
                w.Uint64(*r.remaining);
            } else {
                w.Null();
            }
            if (!r.group.empty()) {
                field(w, "group", r.group);
            }
            w.EndObject();
        }
        w.EndArray();
        w.Key("fuzz");
        w.StartObject();
        w.Key("probability"); w.Double(f._fuzz.probability);
        w.Key("seed"); w.Uint64(f._fuzz.seed);
        w.Key("max_per_request"); w.Uint(f._fuzz.max_per_request);
        std::vector<std::string_view> names;
        for (auto a : f._fuzz.actions) {
            names.push_back(name_of(actions, a));
        }
        field(w, "actions", fmt::format("{}", fmt::join(names, ",")));
        w.Key("max_delay_ms"); w.Uint64(f._fuzz.max_delay.count());
        w.Key("auth"); w.Bool(f._fuzz.auth);
        w.EndObject();
        w.Key("injected");
        w.StartObject();
        for (auto& a : actions) {
            w.Key(a.name.data(), a.name.size());
            auto it = f._injected.find(int(a.value));
            w.Uint64(it == f._injected.end() ? 0 : it->second);
        }
        w.EndObject();
        w.EndObject();
        return sstring(sb.GetString(), sb.GetSize());
    });
}

future<> fault_injector::control(std::string_view method, std::string_view body, std::optional<sstring> group) {
    if (method == "DELETE") {
        if (group && group->empty()) {
            // Taken for "every rule", it would disarm the other tests too.
            throw bad_control("group must not be empty");
        }
        co_return co_await container().invoke_on(0, [group = std::move(group)] (fault_injector& f) {
            if (!group) {
                f._rules.clear();
            } else {
                std::erase_if(f._rules, [&] (const rule& r) { return r.group == *group; });
            }
            return f.publish();
        });
    }
    rapidjson::Document doc;
    doc.Parse(body.data(), body.size());
    if (doc.HasParseError()) {
        throw bad_control("the body is not JSON");
    }
    object_reader r(doc, "the body");
    std::vector<rule> rules;
    if (auto v = r.get("rules")) {
        if (!v->IsArray()) {
            throw bad_control("rules must be an array");
        }
        for (auto& rv : v->GetArray()) {
            rules.push_back(parse_rule(rv));
        }
    }
    auto fuzz = r.get("fuzz");
    r.done();
    // The fuzz settings are applied over shard 0's in the same step, so that
    // a request changes only what it names, even with another one under way.
    // The body outlives the call, so shard 0 can read it in place.
    co_await container().invoke_on(0, [rules = std::move(rules), fuzz] (fault_injector& f) mutable {
        if (fuzz) {
            auto cfg = f._fuzz;
            bool reseed = false;
            parse_fuzz(*fuzz, cfg, reseed);
            f._fuzz = std::move(cfg);
            if (reseed) {
                f._rng.seed(f._fuzz.seed);
            }
            f._failing.clear();
        }
        std::ranges::move(rules, std::back_inserter(f._rules));
        return f.publish();
    });
}

void fault_injector::set_routes(httpd::routes& r) {
    using enum httpd::operation_type;
    static constexpr const char* path = "/__labaz/faults";

    auto make = [this] {
        return new control_handler([this] (request& req, std::unique_ptr<reply> rep) -> future<std::unique_ptr<reply>> {
            if (req._method != "GET") {
                sstring body;
                if (req.content_stream) {
                    body = co_await util::read_entire_stream_contiguous(*req.content_stream);
                }
                co_await control(req._method, body, req.has_query_param("group")
                        ? std::optional<sstring>(req.get_query_param("group")) : std::nullopt);
            }
            co_return json_reply(std::move(rep), status::ok, co_await state_json());
        });
    };
    r.put(GET, path, make());
    r.put(POST, path, make());
    r.put(DELETE, path, make());
}

sstring fault_param(const request& req, const sstring& name) {
    if (!req.param.exists(name) || req.param.at(name).size() <= 1) {
        return "";
    }
    try {
        return req.get_path_param(name);
    } catch (...) {
        return "";
    }
}

// Whether a client retrying the request after its reply was lost gets what
// the first attempt got. A POST starts a second upload or session, or finds a
// completed one gone; a PATCH commits a session that is gone; a bucket's PUT
// or DELETE finds it already there or gone; a DELETE finds its object, upload
// or session gone, which only S3's DeleteObject answers with success, even a
// conditional one; a GCS upload's chunk is refused once the upload holds it;
// and a conditional write finds the object the first attempt wrote.
static bool runs_again_the_same(const request& req, std::string_view facade, bool has_key) {
    if (!has_key || req._method == "POST" || req._method == "PATCH") {
        return false;
    }
    if (req._method == "DELETE") {
        return facade == "s3" && !req.has_query_param("uploadId");
    }
    if (req._method == "PUT" && facade == "gcs" && req.has_query_param("upload_id")) {
        return false;
    }
    for (auto h : {"x-amz-copy-source-if-match", "x-amz-copy-source-if-none-match",
                   "x-amz-copy-source-if-modified-since", "x-amz-copy-source-if-unmodified-since"}) {
        if (req._headers.contains(h)) {
            return false;
        }
    }
    return !req._headers.contains("If-None-Match") && !req._headers.contains("If-Match")
        && !req._headers.contains("X-Labaz-If-Generation-Match")
        && !req.has_query_param("ifGenerationMatch") && !req.has_query_param("ifGenerationNotMatch")
        && !req.has_query_param("ifMetagenerationMatch") && !req.has_query_param("ifMetagenerationNotMatch");
}

fault_target fault_injector::target(const request& req, sstring facade, sstring bucket, sstring key) const {
    fault_target t;
    t.facade = std::move(facade);
    t.method = req._method;
    t.bucket = std::move(bucket);
    t.key = std::move(key);
    for (auto& name : _query_names) {
        if (req.has_query_param(name)) {
            t.query.push_back(name);
            t.query.push_back(sstring(fmt::format("{}={}", name, req.get_query_param(name))));
        }
    }
    t.url = req._url;
    t.range = req.get_header("Range");
    auto local = req.get_server_address();
    t.fuzz = std::ranges::none_of(_unfuzzed, [&] (const socket_address& a) {
        return a.port() == local.port() && (a.addr().is_addr_any() || a.addr() == local.addr());
    });
    t.repeatable = runs_again_the_same(req, t.facade, !t.key.empty());
    return t;
}

} // namespace labaz
