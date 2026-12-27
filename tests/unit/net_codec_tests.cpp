#include "one-xfs-sync/utils/net_codec.hpp"

#include <cassert>
#include <iostream>
#include <string>
#include <vector>

namespace {

using msg_t = net_codec::net_message_t;

void test_factories() {
    // Валидное создание пустых сообщений
    {
        auto ok = net_codec::make_empty_msg(msg_t::OK, 10);
        assert(ok.has_value());
        assert(ok->type == msg_t::OK);
        assert(ok->session_id == 10);
        assert(ok->payload_size == 0);
        assert(std::holds_alternative<std::monostate>(ok->payload));

        assert(net_codec::make_empty_msg(msg_t::STOP_WORK, 20).has_value());
        assert(net_codec::make_empty_msg(msg_t::REGISTER_WORKER, 30).has_value());
    }

    // Валидное создание сообщений с количеством потоков
    {
        auto req = net_codec::make_threads_msg(msg_t::ALLOC_THREADS_REQ, 42, 8);
        assert(req.has_value());
        assert(req->payload_size == sizeof(uint16_t));
        assert(std::get<uint16_t>(req->payload) == 8);

        auto resp = net_codec::make_threads_msg(msg_t::ALLOC_THREADS_RESP, 42, 4);
        assert(resp.has_value());
        assert(std::get<uint16_t>(resp->payload) == 4);
    }

    // Валидное создание PATH_REQ (обычный и пустой путь)
    {
        auto path_msg = net_codec::make_path_req(100, "/mnt/xfs/data");
        assert(path_msg.has_value());
        assert(path_msg->type == msg_t::PATH_REQ);
        assert(path_msg->payload_size == 13);
        assert(std::get<std::string>(path_msg->payload) == "/mnt/xfs/data");

        auto empty_path = net_codec::make_path_req(101, "");
        assert(empty_path.has_value());
        assert(empty_path->payload_size == 0);
        assert(std::get<std::string>(empty_path->payload).empty());
    }

    // Несовпадение типа сообщения и фабрики
    {
        assert(!net_codec::make_empty_msg(msg_t::ALLOC_THREADS_REQ, 1).has_value());
        assert(!net_codec::make_empty_msg(msg_t::PATH_REQ, 1).has_value());
        assert(!net_codec::make_threads_msg(msg_t::OK, 1, 4).has_value());
        assert(!net_codec::make_threads_msg(msg_t::PATH_REQ, 1, 4).has_value());
        assert(!net_codec::make_empty_msg(static_cast<msg_t>(99), 1).has_value());
    }

    // Превышение максимальной длины пути (> 4096)
    {
        std::string too_long_path(5000, 'a');
        assert(!net_codec::make_path_req(1, too_long_path).has_value());

        std::string max_valid_path(4096, 'b');
        auto valid = net_codec::make_path_req(1, max_valid_path);
        assert(valid.has_value());
        assert(valid->payload_size == 4096);
    }
}

void test_expected_frame_size() {
    const std::size_t hdr_size = net_codec::get_header_size();

    // Валидный заголовок пустого сообщения (payload_size = 0)
    {
        auto msg = net_codec::make_empty_msg(msg_t::REGISTER_WORKER, 777);
        auto raw = net_codec::encode(*msg);
        assert(raw.has_value());
        assert(net_codec::expected_frame_size(*raw) == hdr_size);
    }

    // Валидный заголовок сообщения с потоками (payload_size = 2)
    {
        auto msg = net_codec::make_threads_msg(msg_t::ALLOC_THREADS_REQ, 777, 16);
        auto raw = net_codec::encode(*msg);
        assert(raw.has_value());
        assert(net_codec::expected_frame_size(*raw) == hdr_size + sizeof(uint16_t));
    }

    // Валидный заголовок PATH_REQ (передаём только первые 11 байт заголовка)
    {
        auto msg = net_codec::make_path_req(777, "/var/log/syslog"); // длина 15
        auto raw = net_codec::encode(*msg);
        assert(raw.has_value());

        std::span<const uint8_t> only_header(raw->data(), hdr_size);
        assert(net_codec::expected_frame_size(only_header) == hdr_size + 15);
    }

    // Невалидные заголовки
    {
        // Слишком короткий буфер (< HEADER_SIZE)
        std::vector<uint8_t> short_buf(hdr_size - 1, 0x00);
        assert(!net_codec::expected_frame_size(short_buf).has_value());

        // Неизвестный тип сообщения
        std::vector<uint8_t> unknown_type(hdr_size, 0x00);
        unknown_type[0] = 0xFF;
        assert(!net_codec::expected_frame_size(unknown_type).has_value());

        // Невалидный payload_size для OK (указано 2 вместо 0)
        std::vector<uint8_t> bad_ok_size(hdr_size, 0x00);
        bad_ok_size[0] = static_cast<uint8_t>(msg_t::OK);
        bad_ok_size[10] = 0x02;
        assert(!net_codec::expected_frame_size(bad_ok_size).has_value());

        // Превышение MAX_PATH_LEN в заголовке PATH_REQ (указано 5000 = 0x1388)
        std::vector<uint8_t> huge_path(hdr_size, 0x00);
        huge_path[0] = static_cast<uint8_t>(msg_t::PATH_REQ);
        huge_path[9] = 0x13;
        huge_path[10] = 0x88;
        assert(!net_codec::expected_frame_size(huge_path).has_value());
    }
}

void test_encode() {
    const std::size_t hdr_size = net_codec::get_header_size();

    // Проверка раскладки байтов (Big Endian) для ALLOC_THREADS_REQ
    {
        auto msg = net_codec::make_threads_msg(msg_t::ALLOC_THREADS_REQ, 0x0102030405060708ULL, 0x0A0B);
        assert(msg.has_value());

        auto encoded = net_codec::encode(*msg);
        assert(encoded.has_value());
        assert(encoded->size() == hdr_size + 2);

        const std::vector<uint8_t> expected_bytes = {
            0x01,                                           // ALLOC_THREADS_REQ
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, // session_id
            0x00, 0x02,                                     // payload_size (2)
            0x0A, 0x0B                                      // thread_count
        };
        assert(*encoded == expected_bytes);
    }

    // Проверка раскладки байтов для PATH_REQ ("/tmp")
    {
        auto msg = net_codec::make_path_req(0x1122334455667788ULL, "/tmp");
        assert(msg.has_value());

        auto encoded = net_codec::encode(*msg);
        assert(encoded.has_value());
        assert(encoded->size() == hdr_size + 4);

        const std::vector<uint8_t> expected_bytes = {
            0x06,                                           // PATH_REQ
            0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, // session_id
            0x00, 0x04,                                     // payload_size (4)
            '/', 't', 'm', 'p'                              // payload (ASCII байты)
        };
        assert(*encoded == expected_bytes);
    }

    // Ошибка при ручной подмене полей структуры net_message (нарушение инварианта)
    {
        // payload_size не совпадает с реальной длиной строки
        net_codec::net_message bad_size{msg_t::PATH_REQ, 1, 99, std::string("/tmp")};
        assert(!net_codec::encode(bad_size).has_value());

        // Тип OK, но внутри variant лежит число вместо monostate
        net_codec::net_message bad_variant{msg_t::OK, 1, 0, uint16_t{5}};
        assert(!net_codec::encode(bad_variant).has_value());

        // Неизвестный тип сообщения
        net_codec::net_message unknown{static_cast<msg_t>(99), 1, 0, std::monostate{}};
        assert(!net_codec::encode(unknown).has_value());
    }
}

void test_round_trip() {
    auto check_round_trip = [](const net_codec::net_message& orig) {
        auto raw = net_codec::encode(orig);
        assert(raw.has_value());

        auto full_sz = net_codec::get_full_msg_size(orig);
        assert(full_sz.has_value());
        assert(*full_sz == raw->size());

        auto decoded = net_codec::decode(*raw);
        assert(decoded.has_value());
        assert(decoded->type == orig.type);
        assert(decoded->session_id == orig.session_id);
        assert(decoded->payload_size == orig.payload_size);
        assert(decoded->payload == orig.payload);
    };

    check_round_trip(*net_codec::make_threads_msg(msg_t::ALLOC_THREADS_REQ, 9876543210ULL, 16));
    check_round_trip(*net_codec::make_threads_msg(msg_t::ALLOC_THREADS_RESP, 0ULL, 0));
    check_round_trip(*net_codec::make_empty_msg(msg_t::OK, UINT64_MAX));
    check_round_trip(*net_codec::make_empty_msg(msg_t::STOP_WORK, 42ULL));
    check_round_trip(*net_codec::make_empty_msg(msg_t::REGISTER_WORKER, 100500ULL));
    check_round_trip(*net_codec::make_path_req(555ULL, "/home/user/project/file_с_кириллицей.txt"));
    check_round_trip(*net_codec::make_path_req(556ULL, ""));
}

void test_decode_invalid_and_concatenated() {
    const std::size_t hdr_size = net_codec::get_header_size();

    // Пустой и неполный заголовок
    {
        std::vector<uint8_t> empty{};
        assert(!net_codec::decode(empty).has_value());

        std::vector<uint8_t> truncated_hdr(hdr_size - 1, 0x00);
        truncated_hdr[0] = static_cast<uint8_t>(msg_t::OK);
        assert(!net_codec::decode(truncated_hdr).has_value());
    }

    // Обрезанное тело сообщения (не хватает 1 байта до payload_size)
    {
        auto path_msg = net_codec::make_path_req(1, "/usr/local/bin");
        auto raw = net_codec::encode(*path_msg);
        assert(raw.has_value());

        std::span<const uint8_t> truncated_body(raw->data(), raw->size() - 1);
        assert(!net_codec::decode(truncated_body).has_value());
    }

    // Несоответствие type и payload_size в сыром пакете
    {
        // OK с payload_size = 1
        std::vector<uint8_t> ok_with_payload(hdr_size + 1, 0x00);
        ok_with_payload[0] = static_cast<uint8_t>(msg_t::OK);
        ok_with_payload[10] = 0x01;
        assert(!net_codec::decode(ok_with_payload).has_value());

        // ALLOC_THREADS_RESP с payload_size = 1 вместо 2
        std::vector<uint8_t> bad_threads(hdr_size + 1, 0x00);
        bad_threads[0] = static_cast<uint8_t>(msg_t::ALLOC_THREADS_RESP);
        bad_threads[10] = 0x01;
        assert(!net_codec::decode(bad_threads).has_value());
    }

    // Склеенные пакеты в одном буфере (decode должен корректно вычитать первый пакет)
    {
        auto msg1 = net_codec::make_path_req(1, "/first/path");
        auto msg2 = net_codec::make_empty_msg(msg_t::OK, 2);

        auto raw1 = net_codec::encode(*msg1);
        auto raw2 = net_codec::encode(*msg2);
        std::vector<uint8_t> stream = *raw1;
        stream.insert(stream.end(), raw2->begin(), raw2->end());

        auto decoded1 = net_codec::decode(stream);
        assert(decoded1.has_value());
        assert(decoded1->session_id == 1);
        assert(std::get<std::string>(decoded1->payload) == "/first/path");
    }
}

} // namespace

int main() {
    test_factories();
    test_expected_frame_size();
    test_encode();
    test_round_trip();
    test_decode_invalid_and_concatenated();

    std::cout << "All net_codec tests passed successfully!\n";
    return 0;
}
