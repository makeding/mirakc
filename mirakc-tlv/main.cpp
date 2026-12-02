#include <aribtlv/demuxer.hpp>
#include "filter.hpp"
#include "record.hpp"
#include "mirakc_tlv.h"

#include <array>
#include <cstdint>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <tuple>

static void json_string(std::string_view value) {
    static constexpr char hex[] = "0123456789abcdef";
    std::cout << '"';
    for (unsigned char c : value) {
        if (c == '"' || c == '\\') std::cout << '\\' << static_cast<char>(c);
        else if (c < 0x20) std::cout << "\\u00" << hex[c >> 4] << hex[c & 15];
        else std::cout << static_cast<char>(c);
    }
    std::cout << '"';
}

class Scanner final : public aribtlv::Sink {
public:
    std::set<unsigned> include;
    std::set<unsigned> exclude;
    bool done = false;

    void onService(const aribtlv::ServiceInfo&) override {}
    void onTrack(const aribtlv::TrackInfo&) override {}
    void onAccessUnit(aribtlv::AccessUnit&&) override {}
    void onError(const aribtlv::Error& error) override {
        std::cerr << error.message << '\n';
    }

    void onMhSdtSnapshot(const aribtlv::MhSdtSnapshot& snapshot) override {
        if (!snapshot.current_next || snapshot.table_id != 0x9f || done) return;
        std::cout << '[';
        bool first = true;
        for (const auto& service : snapshot.services) {
            if ((!include.empty() && !include.contains(service.service_id)) ||
                exclude.contains(service.service_id)) continue;
            if (!first) std::cout << ',';
            first = false;
            std::cout << "{\"nid\":" << snapshot.original_network_id
                      << ",\"tsid\":" << snapshot.tlv_stream_id
                      << ",\"sid\":" << service.service_id
                      << ",\"type\":" << static_cast<unsigned>(service.service_type)
                      << ",\"name\":";
            json_string(service.service_name);
            std::cout << '}';
        }
        std::cout << "]\n";
        done = true;
    }
};

class EitCollector final : public aribtlv::Sink {
    using Key = std::tuple<std::uint32_t, unsigned, unsigned, unsigned, unsigned, unsigned>;
    std::map<Key, aribtlv::EventInfo> events;
    static unsigned u16(const std::uint8_t* p) { return (unsigned(p[0]) << 8) | p[1]; }
public:
    std::set<unsigned> include, exclude;
    bool present_following = false;
    void onService(const aribtlv::ServiceInfo&) override {}
    void onTrack(const aribtlv::TrackInfo&) override {}
    void onAccessUnit(aribtlv::AccessUnit&&) override {}
    void onError(const aribtlv::Error& e) override { std::cerr << e.message << '\n'; }
    void onEventInfo(const aribtlv::EventInfo& e) override {
        events[{e.context_id, e.table_id, e.service_id, e.section_number, e.version, e.event_id}] = e;
    }
    void onSignallingMessage(aribtlv::SignallingMessage&& message) override {
        const auto& d = message.data;
        std::size_t pos;
        if (message.message_id == 0x8000 || message.message_id == 0x8002) pos = 5;
        else if (message.message_id == 0x0000 && d.size() >= 8) pos = 8 + std::size_t(d[7]) * 4;
        else return;
        while (pos + 3 <= d.size()) {
            const auto* p = d.data() + pos;
            unsigned id = p[0];
            std::size_t size = id >= 0x81 && id != 0x81 ? 3 + (u16(p + 1) & 0xfff) :
                (pos + 4 <= d.size() ? 4 + u16(p + 2) : 0);
            if (!size || pos + size > d.size()) return;
            if (((present_following && id == 0x8b) || (!present_following && id >= 0x8c && id <= 0x9b)) && size >= 18 && (p[5] & 1)) section(message.context_id, p, size);
            pos += size;
        }
    }
    void section(std::uint32_t context, const std::uint8_t* p, std::size_t size) {
        unsigned sid = u16(p + 3), id = p[0], number = p[6];
        if ((!include.empty() && !include.contains(sid)) || exclude.contains(sid)) return;
        std::cout << "{\"originalNetworkId\":" << u16(p + 10)
                  << ",\"transportStreamId\":" << u16(p + 8)
                  << ",\"serviceId\":" << sid
                  << ",\"tableId\":" << id
                  << ",\"sectionNumber\":" << number << ",\"lastSectionNumber\":" << unsigned(p[7])
                  << ",\"segmentLastSectionNumber\":" << unsigned(p[12])
                  << ",\"versionNumber\":" << unsigned((p[5] >> 1) & 31) << ",\"events\":[";
        bool first = true;
        for (std::size_t off = 14; off + 12 <= size - 4;) {
            auto event_id = u16(p + off);
            auto it = events.find({context, id, sid, number, (p[5] >> 1) & 31, event_id});
            if (it != events.end()) {
                const auto& e = it->second;
                if (!first) std::cout << ',';
                first = false;
                std::cout << "{\"eventId\":" << event_id << ",\"startTime\":";
                if (e.start_time_unix_milliseconds) std::cout << *e.start_time_unix_milliseconds; else std::cout << "null";
                std::cout << ",\"duration\":";
                if (e.duration_seconds) std::cout << std::uint64_t(*e.duration_seconds) * 1000; else std::cout << "null";
                std::cout << ",\"scrambled\":" << (e.free_ca_mode ? "true" : "false") << ",\"descriptors\":[{\"$type\":\"ShortEvent\",\"eventName\":";
                json_string(e.title); std::cout << ",\"text\":"; json_string(e.description); std::cout << '}';
                if (!e.genres.empty()) {
                    std::cout << ",{\"$type\":\"Content\",\"nibbles\":[";
                    bool first_genre = true;
                    for (const auto& g : e.genres) {
                        if (!first_genre) std::cout << ',';
                        first_genre = false;
                        std::cout << '[' << unsigned(g.level1) << ',' << unsigned(g.level2) << ',' << unsigned(g.user1) << ',' << unsigned(g.user2) << ']';
                    }
                    std::cout << "]}";
                }
                if (!e.extended_items.empty()) {
                    std::cout << ",{\"$type\":\"ExtendedEvent\",\"items\":[";
                    bool first_item = true;
                    for (const auto& item : e.extended_items) {
                        if (!first_item) std::cout << ',';
                        first_item = false;
                        std::cout << '['; json_string(item.description); std::cout << ','; json_string(item.value); std::cout << ']';
                    }
                    std::cout << "]}";
                }
                auto language = [](const std::string& code) -> unsigned {
                    return code.size() == 3 ? (unsigned(static_cast<unsigned char>(code[0])) << 16) |
                        (unsigned(static_cast<unsigned char>(code[1])) << 8) |
                        unsigned(static_cast<unsigned char>(code[2])) : 0;
                };
                for (const auto& component : e.audio_components) {
                    const auto& a = component.audio;
                    std::cout << ",{\"$type\":\"AudioComponent\",\"streamContent\":" << unsigned(a.stream_content)
                              << ",\"componentType\":" << unsigned(a.component_type)
                              << ",\"componentTag\":" << a.component_tag
                              << ",\"simulcastGroupTag\":" << unsigned(a.simulcast_group_tag)
                              << ",\"esMultiLingualFlag\":" << (a.es_multi_lingual ? "true" : "false")
                              << ",\"mainComponentFlag\":" << (a.main_component ? "true" : "false")
                              << ",\"qualityIndicator\":" << unsigned(a.quality_indicator)
                              << ",\"samplingRate\":" << unsigned(a.sampling_rate_code)
                              << ",\"languageCode\":" << language(component.language);
                    if (a.es_multi_lingual) std::cout << ",\"languageCode2\":" << language(a.secondary_language);
                    std::cout << ",\"text\":"; json_string(component.text); std::cout << '}';
                }
                if (e.series) {
                    const auto& s = *e.series;
                    std::cout << ",{\"$type\":\"Series\",\"seriesId\":" << s.series_id
                              << ",\"repeatLabel\":" << unsigned(s.repeat_label)
                              << ",\"programPattern\":" << unsigned(s.program_pattern);
                    if (s.expire_date_mjd) std::cout << ",\"expireDate\":" << (std::int64_t(*s.expire_date_mjd) - 40587) * 86400000 - 32400000;
                    std::cout << ",\"episodeNumber\":" << s.episode_number
                              << ",\"lastEpisodeNumber\":" << s.last_episode_number
                              << ",\"seriesName\":"; json_string(s.name); std::cout << '}';
                }
                std::cout << "]}";
            }
            off += 12 + (u16(p + off + 10) & 0xfff);
        }
        std::cout << "]}" << std::endl;
    }
};

extern "C" int mirakc_tlv_run(int argc, const char *const *argv) {
    if (argc == 7 && std::string_view(argv[1]) == "record-service" &&
        std::string_view(argv[2]).starts_with("--sid=") && std::string_view(argv[3]).starts_with("--file=") &&
        std::string_view(argv[4]).starts_with("--chunk-size=") && std::string_view(argv[5]).starts_with("--num-chunks=") &&
        std::string_view(argv[6]).starts_with("--start-pos="))
        return record_service(std::stoul(std::string(std::string_view(argv[2]).substr(6))),
            std::string(std::string_view(argv[3]).substr(7)),
            std::stoull(std::string(std::string_view(argv[4]).substr(13))),
            std::stoull(std::string(std::string_view(argv[5]).substr(13))),
            std::stoull(std::string(std::string_view(argv[6]).substr(12))));
    if (argc == 3 && std::string_view(argv[1]) == "filter-service" && std::string_view(argv[2]).starts_with("--sid="))
        return filter_service(std::stoul(std::string(std::string_view(argv[2]).substr(6))));
    if (argc == 4 && std::string_view(argv[1]) == "filter-program" && std::string_view(argv[2]).starts_with("--sid=") && std::string_view(argv[3]).starts_with("--eid="))
        return filter_program(std::stoul(std::string(std::string_view(argv[2]).substr(6))), std::stoul(std::string(std::string_view(argv[3]).substr(6))));
    if (argc < 2 || (std::string_view(argv[1]) != "scan-services" && std::string_view(argv[1]) != "collect-eits" && std::string_view(argv[1]) != "collect-eitpf")) {
        std::cerr << "usage: mirakc-tlv {scan-services|collect-eits|collect-eitpf} [--sids=SID] [--xsids=SID]\n";
        return 1;
    }
    Scanner scanner;
    EitCollector collector;
    collector.present_following = std::string_view(argv[1]) == "collect-eitpf";
    for (int i = 2; i < argc; ++i) {
        std::string_view arg(argv[i]);
        if (arg.starts_with("--sids=")) { auto sid = std::stoul(std::string(arg.substr(7))); scanner.include.insert(sid); collector.include.insert(sid); }
        else if (arg.starts_with("--xsids=")) { auto sid = std::stoul(std::string(arg.substr(8))); scanner.exclude.insert(sid); collector.exclude.insert(sid); }
        else return 1;
    }
    const bool scan = std::string_view(argv[1]) == "scan-services";
    aribtlv::Demuxer demuxer(scan ? static_cast<aribtlv::Sink&>(scanner) : static_cast<aribtlv::Sink&>(collector));
    std::array<std::uint8_t, 65536> buffer;
    while ((!scan || !scanner.done) && std::cin) {
        std::cin.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
        auto size = std::cin.gcount();
        if (size > 0) demuxer.push(buffer.data(), static_cast<std::size_t>(size));
    }
    if (!scanner.done) demuxer.flush();
    return !scan || scanner.done ? 0 : 1;
}
