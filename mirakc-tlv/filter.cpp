#include "filter.hpp"

#include <aribtlv/demuxer.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <vector>

namespace {
bool prefix_matches(const std::array<std::uint8_t, 16>& address,
                    const std::array<std::uint8_t, 16>& prefix, unsigned bits) {
    for (unsigned i = 0; i < bits / 8; ++i)
        if (address[i] != prefix[i]) return false;
    if (bits % 8) {
        const auto mask = static_cast<std::uint8_t>(0xffU << (8 - bits % 8));
        if ((address[bits / 8] & mask) != (prefix[bits / 8] & mask)) return false;
    }
    return true;
}

class ServiceFilter final : public aribtlv::Sink {
public:
    explicit ServiceFilter(unsigned sid, std::optional<unsigned> eid) : sid_(sid), eid_(eid) {}
    void onService(const aribtlv::ServiceInfo&) override {}
    void onTrack(const aribtlv::TrackInfo&) override {}
    void onAccessUnit(aribtlv::AccessUnit&&) override {}
    void onError(const aribtlv::Error& error) override { std::cerr << error.message << '\n'; }
    void onAddressMap(const aribtlv::AddressMap& map) override {
        if (map.current_next) services_ = map.services;
    }
    void onIpDataFlow(const aribtlv::IpDataFlow& flow) override { flows_[flow.context_id] = flow; }
    void onEventInfo(const aribtlv::EventInfo& event) override {
        if (eid_ && event.current_next && event.service_id == sid_ && event.event_id == *eid_ &&
            event.start_time_unix_milliseconds && event.duration_seconds) {
            start_ = *event.start_time_unix_milliseconds;
            end_ = *start_ + std::int64_t(*event.duration_seconds) * 1000;
        }
    }
    void onMhTot(const aribtlv::MhTotInfo& clock) override { now_ = clock.time_unix_milliseconds; }
    void onTransportNtpClock(const aribtlv::TransportNtpClock& clock) override {
        now_ = clock.transmit_time.value * 1000 / clock.transmit_time.timescale - 2208988800000LL;
    }
    bool active() const { return !eid_ || (start_ && end_ && now_ && *now_ >= *start_ && *now_ < *end_); }
    bool ended() const { return eid_ && end_ && now_ && *now_ >= *end_; }

    bool selected(unsigned context) const {
        const auto found = flows_.find(context);
        if (found == flows_.end() || services_.empty()) return false;
        bool mapped = false;
        for (const auto& service : services_) {
            const auto& flow = found->second;
            if (service.ip_version != flow.ip_version ||
                !prefix_matches(flow.source_address, service.source_address, service.source_prefix_length) ||
                !prefix_matches(flow.destination_address, service.destination_address, service.destination_prefix_length)) continue;
            mapped = true;
            if (service.service_id == sid_) return true;
        }
        return !mapped;
    }

    bool ready() const { return !services_.empty(); }
private:
    unsigned sid_;
    std::optional<unsigned> eid_;
    std::optional<std::int64_t> start_, end_, now_;
    std::vector<aribtlv::AddressMapService> services_;
    std::map<unsigned, aribtlv::IpDataFlow> flows_;
};
}

int filter(unsigned sid, std::optional<unsigned> eid) {
    ServiceFilter filter(sid, eid);
    aribtlv::Demuxer demuxer(filter);
    std::set<unsigned> initialized;
    std::map<unsigned, std::vector<unsigned char>> headers;
    std::array<unsigned char, 4> header;
    char byte;
    while (std::cin.get(byte)) {
        if (static_cast<unsigned char>(byte) != 0x7f) continue;
        header[0] = 0x7f;
        if (!std::cin.read(reinterpret_cast<char*>(header.data() + 1), 3)) return 1;
        if (header[1] != 0x01 && header[1] != 0x02 && header[1] != 0x03 &&
            header[1] != 0xfe && header[1] != 0xff) continue;
        const std::size_t size = (std::size_t(header[2]) << 8) | header[3];
        std::vector<unsigned char> packet(header.begin(), header.end());
        packet.resize(size + 4);
        if (!std::cin.read(reinterpret_cast<char*>(packet.data() + 4), size)) return 1;
        demuxer.push(packet.data(), packet.size());
        if (header[1] == 0x03 && size >= 3 && packet[6] == 0x60) {
            const unsigned context = ((unsigned(packet[4]) << 8) | packet[5]) >> 4;
            headers[context] = packet;
        }
        if (filter.ended()) return 0;
        if (!filter.active()) continue;
        if (filter.ready()) {
            for (const auto& [context, initial] : headers) {
                if (filter.selected(context) && !initialized.contains(context) && initial != packet) {
                    std::cout.write(reinterpret_cast<const char*>(initial.data()), initial.size());
                    initialized.insert(context);
                }
            }
        }
        bool emit = header[1] != 0x03;
        if (header[1] == 0x03 && size >= 3) {
            const unsigned context = ((unsigned(packet[4]) << 8) | packet[5]) >> 4;
            const bool selected = filter.ready() && filter.selected(context);
            if (!selected) initialized.erase(context);
            else if (packet[6] == 0x60) initialized.insert(context);
            emit = selected && initialized.contains(context);
        }
        if (emit) std::cout.write(reinterpret_cast<const char*>(packet.data()), packet.size());
    }
    return std::cin.eof() && std::cout ? 0 : 1;
}

int filter_service(unsigned sid) { return filter(sid, std::nullopt); }
int filter_program(unsigned sid, unsigned eid) { return filter(sid, eid); }
