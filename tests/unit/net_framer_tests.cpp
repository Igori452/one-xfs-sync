#include "one-xfs-sync/utils/net_framer.hpp"
#include "one-xfs-sync/utils/net_codec.hpp"

#include <sys/socket.h>
#include <unistd.h>
#include <fcntl.h>

#include <cassert>
#include <iostream>

namespace {

using msg_t = net_codec::net_message_t;

std::vector<uint8_t> make_encoded_empty(msg_t type, uint64_t session_id)
{
    auto msg = net_codec::make_empty_msg(type, session_id);
    assert(msg.has_value());
    auto encoded = net_codec::encode(*msg);
    assert(encoded.has_value());
    return *encoded;
}

std::vector<uint8_t> make_encoded_threads(msg_t type, uint64_t session_id, uint16_t threads)
{
    auto msg = net_codec::make_threads_msg(type, session_id, threads);
    assert(msg.has_value());
    auto encoded = net_codec::encode(*msg);
    assert(encoded.has_value());
    return *encoded;
}

std::vector<uint8_t> make_encoded_path(uint64_t session_id, std::string_view path)
{
    auto msg = net_codec::make_path_req(session_id, path);
    assert(msg.has_value());
    auto encoded = net_codec::encode(*msg);
    assert(encoded.has_value());
    return *encoded;
}

void test_empty_and_initial_state()
{
    net_framer framer;
    assert(!framer.has_message());
    assert(!framer.pop().has_value());

    std::vector<uint8_t> empty;
    assert(framer.feed(empty));
    assert(!framer.has_message());
}

void test_single_complete_message()
{
    net_framer framer;

    // Сообщение с числом потоков
    {
        auto bytes = make_encoded_threads(msg_t::ALLOC_THREADS_REQ, 42, 8);
        assert(framer.feed(bytes));
        assert(framer.has_message());

        auto msg = framer.pop();
        assert(msg.has_value());
        assert(msg->type == msg_t::ALLOC_THREADS_REQ);
        assert(msg->session_id == 42u);
        assert(std::get<uint16_t>(msg->payload) == 8u);

        assert(!framer.has_message());
        assert(!framer.pop().has_value());
    }

    // Сообщение с путём переменной длины
    {
        const std::string expected_path = "/mnt/xfs/volume1/dir/archive.tar";
        auto bytes = make_encoded_path(105, expected_path);
        assert(framer.feed(bytes));
        assert(framer.has_message());

        auto msg = framer.pop();
        assert(msg.has_value());
        assert(msg->type == msg_t::PATH_REQ);
        assert(msg->session_id == 105u);
        assert(std::get<std::string>(msg->payload) == expected_path);
        assert(!framer.has_message());
    }
}

void test_multiple_messages_in_one_chunk()
{
    net_framer framer;

    auto m1 = make_encoded_empty(msg_t::OK, 100);
    auto m2 = make_encoded_threads(msg_t::ALLOC_THREADS_RESP, 200, 16);
    auto m3 = make_encoded_path(250, "/var/data/sync_target");
    auto m4 = make_encoded_empty(msg_t::STOP_WORK, 300);

    std::vector<uint8_t> stream;
    stream.insert(stream.end(), m1.begin(), m1.end());
    stream.insert(stream.end(), m2.begin(), m2.end());
    stream.insert(stream.end(), m3.begin(), m3.end());
    stream.insert(stream.end(), m4.begin(), m4.end());

    assert(framer.feed(stream));

    auto res1 = framer.pop();
    assert(res1.has_value());
    assert(res1->type == msg_t::OK);
    assert(res1->session_id == 100u);
    assert(std::holds_alternative<std::monostate>(res1->payload));

    auto res2 = framer.pop();
    assert(res2.has_value());
    assert(res2->type == msg_t::ALLOC_THREADS_RESP);
    assert(res2->session_id == 200u);
    assert(std::get<uint16_t>(res2->payload) == 16u);

    auto res3 = framer.pop();
    assert(res3.has_value());
    assert(res3->type == msg_t::PATH_REQ);
    assert(res3->session_id == 250u);
    assert(std::get<std::string>(res3->payload) == "/var/data/sync_target");

    auto res4 = framer.pop();
    assert(res4.has_value());
    assert(res4->type == msg_t::STOP_WORK);
    assert(res4->session_id == 300u);

    assert(!framer.has_message());
}

void test_byte_by_byte_fragmentation()
{
    net_framer framer;
    const std::string long_path(300, 'x');
    auto bytes = make_encoded_path(999, long_path);

    for (std::size_t i = 0; i + 1 < bytes.size(); ++i)
    {
        assert(framer.feed(std::span<const uint8_t>{&bytes[i], 1}));
        assert(!framer.has_message());
    }

    assert(framer.feed(std::span<const uint8_t>{&bytes.back(), 1}));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->session_id == 999u);
    assert(std::get<std::string>(msg->payload) == long_path);
}

void test_split_across_chunks_with_trailing_bytes()
{
    net_framer framer;

    auto m1 = make_encoded_empty(msg_t::OK, 11);           // 11 байт
    auto m2 = make_encoded_path(22, "/tmp/test_path");     // 11 + 14 = 25 байт

    std::vector<uint8_t> full;
    full.insert(full.end(), m1.begin(), m1.end());
    full.insert(full.end(), m2.begin(), m2.end());

    // Первый чанк: 11 байт первого + 6 байт заголовка второго = 17 байт
    assert(framer.feed(std::span<const uint8_t>{full.data(), 17}));
    assert(framer.has_message());

    auto res1 = framer.pop();
    assert(res1.has_value());
    assert(res1->session_id == 11u);
    assert(!framer.has_message());

    // Второй чанк: оставшиеся 19 байт второго сообщения
    assert(framer.feed(std::span<const uint8_t>{full.data() + 17, 19}));
    assert(framer.has_message());

    auto res2 = framer.pop();
    assert(res2.has_value());
    assert(res2->session_id == 22u);
    assert(std::get<std::string>(res2->payload) == "/tmp/test_path");
}

void test_clear_drops_incomplete_buffer()
{
    net_framer framer;

    auto partial = make_encoded_path(555, "/incomplete/path");
    assert(framer.feed(std::span<const uint8_t>{partial.data(), 15}));
    assert(!framer.has_message());

    framer.clear();

    auto fresh = make_encoded_empty(msg_t::STOP_WORK, 777);
    assert(framer.feed(fresh));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->type == msg_t::STOP_WORK);
    assert(msg->session_id == 777u);
}

void test_recv_from_non_blocking_socketpair()
{
    int fds[2];
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);

    int flags = fcntl(fds[0], F_GETFL, 0);
    assert(flags != -1);
    assert(fcntl(fds[0], F_SETFL, flags | O_NONBLOCK) == 0);

    net_framer framer;

    assert(framer.recv_from(fds[0]) == 0u);
    assert(!framer.has_message());

    // Отправляем большое сообщение PATH_REQ на 4096 байт (максимум протокола, > 512 байт буфера recv_from)
    // плюс серию мелких сообщений
    const std::string max_path(4096, 'z');
    std::vector<uint8_t> bulk = make_encoded_path(7777, max_path);

    for (uint64_t i = 0; i < 50; ++i)
    {
        auto m = make_encoded_threads(msg_t::ALLOC_THREADS_REQ, i, static_cast<uint16_t>(i + 1));
        bulk.insert(bulk.end(), m.begin(), m.end());
    }

    ssize_t written = write(fds[1], bulk.data(), bulk.size());
    assert(written == static_cast<ssize_t>(bulk.size()));

    std::size_t read_bytes = framer.recv_from(fds[0]);
    assert(read_bytes == bulk.size());

    auto first = framer.pop();
    assert(first.has_value());
    assert(first->type == msg_t::PATH_REQ);
    assert(first->session_id == 7777u);
    assert(std::get<std::string>(first->payload) == max_path);

    for (uint64_t i = 0; i < 50; ++i)
    {
        auto msg = framer.pop();
        assert(msg.has_value());
        assert(msg->session_id == i);
        assert(std::get<uint16_t>(msg->payload) == static_cast<uint16_t>(i + 1));
    }
    assert(!framer.has_message());

    close(fds[0]);
    close(fds[1]);
}

void test_invalid_header_sets_sticky_error_until_clear()
{
    const std::size_t hdr_size = net_codec::get_header_size();
    net_framer framer;

    // Полный заголовок (11 байт) с неизвестным типом сообщения (0xFF) переводит парсер в ошибку
    std::vector<uint8_t> garbage(hdr_size, 0x01);
    garbage[0] = 0xFF;
    assert(!framer.feed(garbage));
    assert(!framer.has_message());

    // Состояние ошибки «залипает»: даже валидные байты отклоняются до clear()
    auto valid = make_encoded_empty(msg_t::OK, 42);
    assert(!framer.feed(valid));
    assert(!framer.has_message());

    // После явного clear() парсер снова штатно принимает сообщения
    framer.clear();
    assert(framer.feed(valid));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->type == msg_t::OK);
    assert(msg->session_id == 42u);

    // Превышение MAX_PATH_LEN (payload_size = 5000 = 0x1388) в заголовке PATH_REQ сразу даёт ошибку
    framer.clear();
    std::vector<uint8_t> huge_path_hdr(hdr_size, 0x00);
    huge_path_hdr[0] = static_cast<uint8_t>(msg_t::PATH_REQ);
    huge_path_hdr[9] = 0x13;
    huge_path_hdr[10] = 0x88;
    assert(!framer.feed(huge_path_hdr));
}

void test_valid_message_followed_by_garbage()
{
    const std::size_t hdr_size = net_codec::get_header_size();
    net_framer framer;

    auto m1 = make_encoded_empty(msg_t::OK, 123);
    std::vector<uint8_t> stream = m1;

    // Добавляем полный битый заголовок (11 байт) второго кадра
    std::vector<uint8_t> bad_hdr(hdr_size, 0x00);
    bad_hdr[0] = 0xEE;
    stream.insert(stream.end(), bad_hdr.begin(), bad_hdr.end());

    // Первый кадр успевает распарситься, но из-за второго feed() возвращает false
    assert(!framer.feed(stream));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->session_id == 123u);
    assert(!framer.has_message());

    // Последующий вызов feed() всё так же заблокирован до clear()
    auto m2 = make_encoded_empty(msg_t::STOP_WORK, 456);
    assert(!framer.feed(m2));
}

void test_garbage_appended_to_partial_valid_frame()
{
    const std::size_t hdr_size = net_codec::get_header_size();
    net_framer framer;

    auto valid = make_encoded_empty(msg_t::OK, 77); // 11 байт
    // Кладём первые 4 валидных байта — пока всё хорошо
    assert(framer.feed(std::span<const uint8_t>{valid.data(), 4}));
    assert(!framer.has_message());

    // Досылаем оставшиеся 7 байт первого кадра + битый заголовок (11 байт) второго кадра
    std::vector<uint8_t> tail(valid.begin() + 4, valid.end());
    std::vector<uint8_t> bad_hdr(hdr_size, 0x00);
    bad_hdr[0] = 0xAA;
    tail.insert(tail.end(), bad_hdr.begin(), bad_hdr.end());

    assert(!framer.feed(tail));
    assert(framer.has_message());
    assert(framer.pop()->session_id == 77u);
}

} // namespace

int main()
{
    test_empty_and_initial_state();
    test_single_complete_message();
    test_multiple_messages_in_one_chunk();
    test_byte_by_byte_fragmentation();
    test_split_across_chunks_with_trailing_bytes();
    test_clear_drops_incomplete_buffer();
    test_recv_from_non_blocking_socketpair();
    test_invalid_header_sets_sticky_error_until_clear();
    test_valid_message_followed_by_garbage();
    test_garbage_appended_to_partial_valid_frame();

    std::cout << "All net_framer tests passed!\n";
    return 0;
}
