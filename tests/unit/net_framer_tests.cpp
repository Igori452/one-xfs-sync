#include "one-xfs-sync/utils/net_framer.hpp"
#include "one-xfs-sync/utils/net_codec.hpp"

#include <sys/socket.h>
#include <unistd.h>
#include <fcntl.h>

#include <cassert>
#include <cstdint>
#include <iostream>
#include <vector>

namespace {

std::vector<uint8_t> make_encoded(net_codec::net_message_t type,
                                  uint64_t session_id,
                                  std::optional<uint16_t> threads = std::nullopt)
{
    net_codec::net_message msg{type, session_id, threads};
    auto encoded = net_codec::encode(msg);
    assert(encoded.has_value());
    return *encoded;
}

void test_empty_and_initial_state()
{
    net_framer framer;
    assert(!framer.has_message());
    assert(!framer.pop().has_value());

    std::vector<uint8_t> empty;
    // Пустой срез не является ошибкой протокола
    assert(framer.feed(empty));
    assert(!framer.has_message());
}

void test_single_complete_message()
{
    net_framer framer;

    auto bytes = make_encoded(net_codec::net_message_t::ALLOC_THREADS_REQ, 42, 8);
    assert(framer.feed(bytes));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->net_message_t_ == net_codec::net_message_t::ALLOC_THREADS_REQ);
    assert(msg->session_id_ == 42u);
    assert(msg->thread_count_.has_value());
    assert(*msg->thread_count_ == 8u);

    assert(!framer.has_message());
    assert(!framer.pop().has_value());
}

void test_multiple_messages_in_one_chunk()
{
    net_framer framer;

    auto m1 = make_encoded(net_codec::net_message_t::OK, 100);
    auto m2 = make_encoded(net_codec::net_message_t::ALLOC_THREADS_RESP, 200, 16);
    auto m3 = make_encoded(net_codec::net_message_t::STOP_WORK, 300);

    std::vector<uint8_t> stream;
    stream.insert(stream.end(), m1.begin(), m1.end());
    stream.insert(stream.end(), m2.begin(), m2.end());
    stream.insert(stream.end(), m3.begin(), m3.end());

    assert(framer.feed(stream));

    auto res1 = framer.pop();
    assert(res1.has_value());
    assert(res1->net_message_t_ == net_codec::net_message_t::OK);
    assert(res1->session_id_ == 100u);
    assert(!res1->thread_count_.has_value());

    auto res2 = framer.pop();
    assert(res2.has_value());
    assert(res2->net_message_t_ == net_codec::net_message_t::ALLOC_THREADS_RESP);
    assert(res2->session_id_ == 200u);
    assert(res2->thread_count_.has_value());
    assert(*res2->thread_count_ == 16u);

    auto res3 = framer.pop();
    assert(res3.has_value());
    assert(res3->net_message_t_ == net_codec::net_message_t::STOP_WORK);
    assert(res3->session_id_ == 300u);

    assert(!framer.has_message());
}

void test_byte_by_byte_fragmentation()
{
    net_framer framer;
    auto bytes = make_encoded(net_codec::net_message_t::ALLOC_THREADS_REQ, 999, 4);

    for (std::size_t i = 0; i + 1 < bytes.size(); ++i)
    {
        // Неполный кадр — формат валиден (true), но сообщения пока нет (false)
        assert(framer.feed(std::span<const uint8_t>{&bytes[i], 1}));
        assert(!framer.has_message());
    }

    assert(framer.feed(std::span<const uint8_t>{&bytes.back(), 1}));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->session_id_ == 999u);
    assert(msg->thread_count_.value_or(0) == 4u);
}

void test_split_across_chunks_with_trailing_bytes()
{
    net_framer framer;

    auto m1 = make_encoded(net_codec::net_message_t::OK, 11);                   // 9 байт
    auto m2 = make_encoded(net_codec::net_message_t::ALLOC_THREADS_REQ, 22, 2); // 11 байт

    std::vector<uint8_t> full;
    full.insert(full.end(), m1.begin(), m1.end());
    full.insert(full.end(), m2.begin(), m2.end());

    // Первый чанк: 9 байт первого + 4 байта второго = 13 байт
    assert(framer.feed(std::span<const uint8_t>{full.data(), 13}));
    assert(framer.has_message());

    auto res1 = framer.pop();
    assert(res1.has_value());
    assert(res1->session_id_ == 11u);
    assert(!framer.has_message());

    // Второй чанк: оставшиеся 7 байт второго сообщения
    assert(framer.feed(std::span<const uint8_t>{full.data() + 13, 7}));
    assert(framer.has_message());

    auto res2 = framer.pop();
    assert(res2.has_value());
    assert(res2->session_id_ == 22u);
    assert(res2->thread_count_.value_or(0) == 2u);
}

void test_clear_drops_incomplete_buffer()
{
    net_framer framer;

    auto partial = make_encoded(net_codec::net_message_t::OK, 555);
    assert(framer.feed(std::span<const uint8_t>{partial.data(), 4}));
    assert(!framer.has_message());

    framer.clear();

    auto fresh = make_encoded(net_codec::net_message_t::STOP_WORK, 777);
    assert(framer.feed(fresh));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->net_message_t_ == net_codec::net_message_t::STOP_WORK);
    assert(msg->session_id_ == 777u);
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

    // 100 сообщений * 11 байт = 1100 байт (пробиваем буфер 512 байт в recv_from)
    std::vector<uint8_t> bulk;
    for (uint64_t i = 0; i < 100; ++i)
    {
        auto m = make_encoded(net_codec::net_message_t::ALLOC_THREADS_REQ, i, static_cast<uint16_t>(i + 1));
        bulk.insert(bulk.end(), m.begin(), m.end());
    }

    ssize_t written = write(fds[1], bulk.data(), bulk.size());
    assert(written == static_cast<ssize_t>(bulk.size()));

    std::size_t read_bytes = framer.recv_from(fds[0]);
    assert(read_bytes == bulk.size());

    for (uint64_t i = 0; i < 100; ++i)
    {
        auto msg = framer.pop();
        assert(msg.has_value());
        assert(msg->session_id_ == i);
        assert(msg->thread_count_.value_or(0) == static_cast<uint16_t>(i + 1));
    }
    assert(!framer.has_message());

    close(fds[0]);
    close(fds[1]);
}

void test_invalid_header_sets_sticky_error_until_clear()
{
    net_framer framer;

    // 1. Неизвестный тип сообщения (0xFF) сразу переводит парсер в ошибку
    std::vector<uint8_t> garbage = {0xFF, 0x01, 0x02, 0x03};
    assert(!framer.feed(garbage));
    assert(!framer.has_message());

    // 2. Состояние ошибки «залипает»: даже валидные байты отклоняются до clear()
    auto valid = make_encoded(net_codec::net_message_t::OK, 42);
    assert(!framer.feed(valid));
    assert(!framer.has_message());

    // 3. После явного clear() парсер снова штатно принимает сообщения
    framer.clear();
    assert(framer.feed(valid));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->net_message_t_ == net_codec::net_message_t::OK);
    assert(msg->session_id_ == 42u);
}

void test_valid_message_followed_by_garbage()
{
    net_framer framer;

    auto m1 = make_encoded(net_codec::net_message_t::OK, 123);
    std::vector<uint8_t> stream = m1;
    stream.push_back(0xEE); // Битый тип второго кадра
    stream.push_back(0x00);

    // Первый кадр успевает распарситься, но из-за второго feed() возвращает false
    assert(!framer.feed(stream));
    assert(framer.has_message());

    auto msg = framer.pop();
    assert(msg.has_value());
    assert(msg->session_id_ == 123u);
    assert(!framer.has_message());

    // Последующий вызов feed() всё так же заблокирован до clear()
    auto m2 = make_encoded(net_codec::net_message_t::STOP_WORK, 456);
    assert(!framer.feed(m2));
}

void test_garbage_appended_to_partial_valid_frame()
{
    net_framer framer;

    auto valid = make_encoded(net_codec::net_message_t::OK, 77); // 9 байт
    // Кладём первые 4 валидных байта — пока всё хорошо
    assert(framer.feed(std::span<const uint8_t>{valid.data(), 4}));
    assert(!framer.has_message());

    // Досылаем оставшиеся 5 байт первого кадра + битый байт второго кадра
    std::vector<uint8_t> tail(valid.begin() + 4, valid.end());
    tail.push_back(0xAA);

    assert(!framer.feed(tail));
    assert(framer.has_message());
    assert(framer.pop()->session_id_ == 77u);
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