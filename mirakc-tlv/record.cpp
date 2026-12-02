#include "record.hpp"
#include <aribtlv/demuxer.hpp>
#include <algorithm>
#include <array>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <vector>

namespace {
bool prefix(const std::array<std::uint8_t, 16>& a, const std::array<std::uint8_t, 16>& b, unsigned bits) {
    for (unsigned i = 0; i < bits / 8; ++i) if (a[i] != b[i]) return false;
    if (bits % 8) { auto mask = static_cast<std::uint8_t>(0xffU << (8 - bits % 8)); if ((a[bits / 8] & mask) != (b[bits / 8] & mask)) return false; }
    return true;
}
class Recorder final : public aribtlv::Sink {
public:
    explicit Recorder(unsigned service) : sid(service) {}
    void onService(const aribtlv::ServiceInfo&) override {}
    void onTrack(const aribtlv::TrackInfo&) override {}
    void onAccessUnit(aribtlv::AccessUnit&&) override {}
    void onError(const aribtlv::Error& e) override { std::cerr << e.message << '\n'; }
    void onMhTot(const aribtlv::MhTotInfo& c) override { now = c.time_unix_milliseconds; }
    void onTransportNtpClock(const aribtlv::TransportNtpClock& c) override {
        now = c.transmit_time.value * 1000 / c.transmit_time.timescale - 2208988800000LL;
    }
    void onAddressMap(const aribtlv::AddressMap& m) override { if (m.current_next) { services = m.services; map_updated = true; } }
    void onIpDataFlow(const aribtlv::IpDataFlow& f) override { flows[f.context_id] = f; }
    bool selected(unsigned context) const {
        auto f = flows.find(context);
        if (services.empty() || f == flows.end()) return false;
        bool mapped = false;
        for (const auto& s : services) {
            if (s.ip_version != f->second.ip_version || !prefix(f->second.source_address, s.source_address, s.source_prefix_length) ||
                !prefix(f->second.destination_address, s.destination_address, s.destination_prefix_length)) continue;
            mapped = true;
            if (s.service_id == sid) return true;
        }
        return !mapped;
    }
    void onEventInfo(const aribtlv::EventInfo& e) override {
        if (e.current_next && e.service_id == sid && e.table_id == 0x8b && e.section_number == 0)
            current = e;
    }
    unsigned sid;
    std::optional<std::int64_t> now;
    std::optional<aribtlv::EventInfo> current;
    std::vector<aribtlv::AddressMapService> services;
    std::map<unsigned, aribtlv::IpDataFlow> flows;
    bool map_updated = false;
};

void quote(const std::string& value) {
    std::cout << '"';
    for (unsigned char c : value) {
        if (c == '"' || c == '\\') std::cout << '\\' << char(c);
        else if (c < 0x20) { static constexpr char hex[] = "0123456789abcdef"; std::cout << "\\u00" << hex[c >> 4] << hex[c & 15]; }
        else std::cout << char(c);
    }
    std::cout << '"';
}
void event(const char* type, const aribtlv::EventInfo& e, std::int64_t now, std::uint64_t pos) {
    std::cout << "{\"type\":\"" << type << "\",\"data\":{\"originalNetworkId\":" << e.original_network_id
              << ",\"transportStreamId\":" << e.tlv_stream_id << ",\"serviceId\":" << e.service_id
              << ",\"event\":{\"eventId\":" << e.event_id << ",\"startTime\":";
    if (e.start_time_unix_milliseconds) std::cout << *e.start_time_unix_milliseconds; else std::cout << "null";
    std::cout << ",\"duration\":";
    if (e.duration_seconds) std::cout << std::uint64_t(*e.duration_seconds) * 1000; else std::cout << "null";
    std::cout << ",\"scrambled\":" << (e.free_ca_mode ? "true" : "false")
              << ",\"descriptors\":[{\"$type\":\"ShortEvent\",\"eventName\":";
    quote(e.title); std::cout << ",\"text\":"; quote(e.description); std::cout << '}';
    if (!e.genres.empty()) {
        std::cout << ",{\"$type\":\"Content\",\"nibbles\":[";
        bool first = true;
        for (const auto& g : e.genres) {
            if (!first) std::cout << ','; first = false;
            std::cout << '[' << unsigned(g.level1) << ',' << unsigned(g.level2) << ',' << unsigned(g.user1) << ',' << unsigned(g.user2) << ']';
        }
        std::cout << "]}";
    }
    if (!e.extended_items.empty()) {
        std::cout << ",{\"$type\":\"ExtendedEvent\",\"items\":[";
        bool first = true;
        for (const auto& item : e.extended_items) {
            if (!first) std::cout << ','; first = false;
            std::cout << '['; quote(item.description); std::cout << ','; quote(item.value); std::cout << ']';
        }
        std::cout << "]}";
    }
    auto language = [](const std::string& code) -> unsigned {
        return code.size() == 3 ? (unsigned(static_cast<unsigned char>(code[0])) << 16) |
            (unsigned(static_cast<unsigned char>(code[1])) << 8) | unsigned(static_cast<unsigned char>(code[2])) : 0;
    };
    for (const auto& component : e.audio_components) {
        const auto& a = component.audio;
        std::cout << ",{\"$type\":\"AudioComponent\",\"streamContent\":" << unsigned(a.stream_content)
                  << ",\"componentType\":" << unsigned(a.component_type) << ",\"componentTag\":" << a.component_tag
                  << ",\"simulcastGroupTag\":" << unsigned(a.simulcast_group_tag)
                  << ",\"esMultiLingualFlag\":" << (a.es_multi_lingual ? "true" : "false")
                  << ",\"mainComponentFlag\":" << (a.main_component ? "true" : "false")
                  << ",\"qualityIndicator\":" << unsigned(a.quality_indicator)
                  << ",\"samplingRate\":" << unsigned(a.sampling_rate_code)
                  << ",\"languageCode\":" << language(component.language);
        if (a.es_multi_lingual) std::cout << ",\"languageCode2\":" << language(a.secondary_language);
        std::cout << ",\"text\":"; quote(component.text); std::cout << '}';
    }
    if (e.series) {
        const auto& s = *e.series;
        std::cout << ",{\"$type\":\"Series\",\"seriesId\":" << s.series_id
                  << ",\"repeatLabel\":" << unsigned(s.repeat_label) << ",\"programPattern\":" << unsigned(s.program_pattern);
        if (s.expire_date_mjd) std::cout << ",\"expireDate\":" << (std::int64_t(*s.expire_date_mjd) - 40587) * 86400000 - 32400000;
        std::cout << ",\"episodeNumber\":" << s.episode_number << ",\"lastEpisodeNumber\":" << s.last_episode_number
                  << ",\"seriesName\":"; quote(s.name); std::cout << '}';
    }
    std::cout << "]},\"record\":{\"timestamp\":" << now << ",\"pos\":" << pos << "}}}" << std::endl;
}
}

int record_service(unsigned sid, const std::string& path, std::uint64_t chunk_size,
                   std::uint64_t num_chunks, std::uint64_t start_pos) {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    if (!file || !chunk_size || !num_chunks || start_pos >= chunk_size * num_chunks) return 1;
    Recorder recorder(sid);
    aribtlv::Demuxer demuxer(recorder);
    std::optional<aribtlv::EventInfo> active;
    std::set<unsigned> initialized;
    std::map<unsigned, std::vector<unsigned char>> headers;
    std::vector<std::vector<unsigned char>> signalling;
    std::vector<std::vector<unsigned char>> next_signalling;
    std::uint64_t pos = start_pos, capacity = chunk_size * num_chunks;
    std::cout << "{\"type\":\"start\"}" << std::endl;
    auto write = [&](const std::vector<unsigned char>& packet) {
        for (std::size_t offset = 0; offset < packet.size();) {
            if (pos % chunk_size == 0)
                std::cout << "{\"type\":\"chunk\",\"data\":{\"chunk\":{\"timestamp\":" << *recorder.now << ",\"pos\":" << pos << "}}}" << std::endl;
            auto n = std::min<std::uint64_t>(packet.size() - offset, chunk_size - pos % chunk_size);
            file.seekp(pos); file.write(reinterpret_cast<const char*>(packet.data() + offset), n); file.flush();
            if (!file) return false;
            pos = (pos + n) % capacity; offset += n;
        }
        return true;
    };
    std::array<unsigned char, 4> header;
    char byte;
    while (std::cin.get(byte)) {
        if (static_cast<unsigned char>(byte) != 0x7f) continue;
        header[0] = 0x7f;
        if (!std::cin.read(reinterpret_cast<char*>(header.data() + 1), 3)) break;
        if (header[1] != 1 && header[1] != 2 && header[1] != 3 && header[1] != 0xfe && header[1] != 0xff) continue;
        std::size_t size = (std::size_t(header[2]) << 8) | header[3];
        std::vector<unsigned char> packet(header.begin(), header.end());
        packet.resize(size + 4);
        if (!std::cin.read(reinterpret_cast<char*>(packet.data() + 4), size)) break;
        demuxer.push(packet.data(), packet.size());
        if (header[1] == 0xfe) {
            next_signalling.push_back(packet);
            if (recorder.map_updated) {
                signalling = std::move(next_signalling);
                next_signalling.clear();
                recorder.map_updated = false;
            }
        }
        if (header[1] == 3 && size >= 3 && packet[6] == 0x60) {
            const unsigned context = ((unsigned(packet[4]) << 8) | packet[5]) >> 4;
            headers[context] = packet;
        }
        if (!recorder.now) continue;
        const bool has_context = std::any_of(headers.begin(), headers.end(), [&](const auto& h) {
            return recorder.selected(h.first);
        });
        if (recorder.current && has_context && !signalling.empty() && (!active || active->event_id != recorder.current->event_id)) {
            if (active) event("event-end", *active, *recorder.now, pos);
            active = recorder.current;
            event("event-start", *active, *recorder.now, pos);
            for (const auto& section : signalling) if (!write(section)) return 1;
            for (const auto& [context, initial] : headers)
                if (recorder.selected(context)) {
                    if (!write(initial)) return 1;
                    initialized.insert(context);
                }
        } else if (active && recorder.current && active->version != recorder.current->version) {
            active = recorder.current;
            event("event-update", *active, *recorder.now, pos);
        }
        for (const auto& [context, initial] : headers) {
            if (recorder.selected(context) && !initialized.contains(context) && initial != packet) {
                if (!write(initial)) return 1;
                initialized.insert(context);
            }
        }
        if (header[1] == 3 && size >= 3) {
            const unsigned context = ((unsigned(packet[4]) << 8) | packet[5]) >> 4;
            if (!recorder.selected(context)) { initialized.erase(context); continue; }
            if (packet[6] == 0x60) initialized.insert(context);
            if (!initialized.contains(context)) continue;
        }
        if (!write(packet)) return 1;
    }
    if (active && recorder.now) event("event-end", *active, *recorder.now, pos);
    std::cout << "{\"type\":\"stop\",\"data\":{\"reset\":false}}" << std::endl;
    return 0;
}
