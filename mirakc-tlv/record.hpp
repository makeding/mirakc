#pragma once
#include <cstdint>
#include <string>
int record_service(unsigned sid, const std::string& file, std::uint64_t chunk_size,
                   std::uint64_t num_chunks, std::uint64_t start_pos);
