#include "one-xfs-sync/utils/net_codec.hpp"

#include <cassert>
#include <cstdint>
#include <iostream>
#include <vector>

using namespace net_codec;

namespace {

void test_expected_frame_size() {
    // Валидные заголовки
    assert(expected_frame_size(static_cast<uint8_t>(net_message_t::ALLOC_THREADS_REQ)) == FULL_SIZE);
    assert(expected_frame_size(static_cast<uint8_t>(net_message_t::ALLOC_THREADS_RESP)) == FULL_SIZE);
    assert(expected_frame_size(static_cast<uint8_t>(net_message_t::OK)) == HEADER_SIZE);
    assert(expected_frame_size(static_cast<uint8_t>(net_message_t::STOP_WORK)) == HEADER_SIZE);

    // Невалидные заголовки
    assert(!expected_frame_size(0).has_value());
    assert(!expected_frame_size(50).has_value());
    assert(!expected_frame_size(255).has_value());
}

void test_encode() {
    // Проверка раскладки байтов (Big Endian) для полного сообщения
    {
        net_message msg{
            .net_message_t_ = net_message_t::ALLOC_THREADS_REQ,
            .session_id_ = 0x0102030405060708ULL,
            .thread_count_ = 0x0A0B
        };

        auto encoded = encode(msg);
        assert(encoded.has_value());
        assert(encoded->size() == FULL_SIZE);

        const std::vector<uint8_t> expected_bytes = {
            0x01,                                           // ALLOC_THREADS_REQ
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, // session_id_
            0x0A, 0x0B                                      // thread_count_
        };
        assert(*encoded == expected_bytes);
    }

    // Короткое сообщение с заполненным thread_count_ игнорирует это поле
    {
        net_message msg{
            .net_message_t_ = net_message_t::OK,
            .session_id_ = 0x1122334455667788ULL,
            .thread_count_ = 42
        };

        auto encoded = encode(msg);
        assert(encoded.has_value());
        assert(encoded->size() == HEADER_SIZE);

        const std::vector<uint8_t> expected_bytes = {
            0x03,                                           // OK
            0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88  // session_id_
        };
        assert(*encoded == expected_bytes);
    }

    // Ошибка при отсутствии обязательного thread_count_
    {
        net_message req{net_message_t::ALLOC_THREADS_REQ, 123, std::nullopt};
        assert(!encode(req).has_value());

        net_message resp{net_message_t::ALLOC_THREADS_RESP, 123, std::nullopt};
        assert(!encode(resp).has_value());
    }

    // Ошибка при неизвестном типе сообщения
    {
        net_message invalid{static_cast<net_message_t>(99), 123, 4};
        assert(!encode(invalid).has_value());
    }
}

void test_round_trip() {
    auto check_round_trip = [](const net_message& orig) {
        auto raw = encode(orig);
        assert(raw.has_value());

        auto decoded = decode(*raw);
        assert(decoded.has_value());
        assert(decoded->net_message_t_ == orig.net_message_t_);
        assert(decoded->session_id_ == orig.session_id_);
        assert(decoded->thread_count_ == orig.thread_count_);
    };

    check_round_trip({net_message_t::ALLOC_THREADS_REQ, 9876543210ULL, 16});
    check_round_trip({net_message_t::ALLOC_THREADS_RESP, 0ULL, 0});
    check_round_trip({net_message_t::OK, UINT64_MAX, std::nullopt});
    check_round_trip({net_message_t::STOP_WORK, 42ULL, std::nullopt});
}

void test_decode_invalid_inputs() {
    // Пустой буфер
    {
        std::vector<uint8_t> empty{};
        assert(!decode(empty).has_value());
    }

    // Неизвестный тип сообщения в первом байте
    {
        std::vector<uint8_t> bad_header(HEADER_SIZE, 0x00);
        bad_header[0] = 0xFF;
        assert(!decode(bad_header).has_value());
    }

    // Обрезанный буфер (меньше ожидаемого размера)
    {
        std::vector<uint8_t> truncated_full(FULL_SIZE - 1, 0x00);
        truncated_full[0] = static_cast<uint8_t>(net_message_t::ALLOC_THREADS_REQ);
        assert(!decode(truncated_full).has_value());

        std::vector<uint8_t> truncated_hdr(HEADER_SIZE - 1, 0x00);
        truncated_hdr[0] = static_cast<uint8_t>(net_message_t::OK);
        assert(!decode(truncated_hdr).has_value());
    }

    // Буфер с лишними байтами (больше ожидаемого размера)
    {
        std::vector<uint8_t> oversized_hdr(HEADER_SIZE + 1, 0x00);
        oversized_hdr[0] = static_cast<uint8_t>(net_message_t::OK);
        assert(!decode(oversized_hdr).has_value());

        std::vector<uint8_t> oversized_full(FULL_SIZE + 1, 0x00);
        oversized_full[0] = static_cast<uint8_t>(net_message_t::ALLOC_THREADS_RESP);
        assert(!decode(oversized_full).has_value());
    }
}

} //namespace

int main() {
    test_expected_frame_size();
    test_encode();
    test_round_trip();
    test_decode_invalid_inputs();

    std::cout << "All net_codec tests passed successfully!\n";
    return 0;
}