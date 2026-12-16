#undef NDEBUG
#include <cassert>
#include <cstdint>
#include <iostream>

#include "one-xfs-sync/core/connection_core.hpp"
#include "one-xfs-sync/utils/net_codec.hpp"

namespace
{
    std::vector<uint8_t> pack_msg(
        net_codec::net_message_t type,
        uint64_t session_id,
        std::optional<uint16_t> thread_count = std::nullopt)
    {
        net_codec::net_message msg{type, session_id, thread_count};
        auto encoded = net_codec::encode(msg);
        assert(encoded.has_value());
        return std::move(*encoded);
    }

    // Новые подключения (on_new_connection)
    void test_new_client_connection()
    {
        connection_core core{4};

        auto reply = core.on_new_connection(10, fd_type::CLIENT_FD);
        assert(reply.has_value());
        assert(reply->target_fd == 10);
        assert(!reply->close_fd);
        assert(reply->msg.has_value());
        assert(reply->msg->net_message_t_ == net_codec::net_message_t::ALLOC_THREADS_REQ);
        assert(reply->msg->session_id_ == 1ULL);
        assert(reply->msg->thread_count_.has_value());
        assert(*reply->msg->thread_count_ == 4U);
        assert(!core.client_is_ready(10));

        // Второй клиент получает следующий session_id
        auto reply2 = core.on_new_connection(11, fd_type::CLIENT_FD);
        assert(reply2.has_value());
        assert(reply2->msg->session_id_ == 2ULL);
    }

    void test_new_worker_and_invalid_connections()
    {
        connection_core core{4};

        // Воркер при подключении не получает ответа
        assert(!core.on_new_connection(20, fd_type::WORKER_FD).has_value());
        assert(!core.client_is_ready(20));

        // Отрицательные fd игнорируются
        assert(!core.on_new_connection(-1, fd_type::CLIENT_FD).has_value());
        assert(!core.on_new_connection(-5, fd_type::WORKER_FD).has_value());

        // Дубликаты fd игнорируются
        assert(core.on_new_connection(10, fd_type::CLIENT_FD).has_value());
        assert(!core.on_new_connection(10, fd_type::CLIENT_FD).has_value());
        assert(!core.on_new_connection(10, fd_type::WORKER_FD).has_value());
        assert(!core.on_new_connection(20, fd_type::CLIENT_FD).has_value());
    }

    // Полный цикл успешного рукопожатия
    void test_full_handshake_and_take_ready_connection()
    {
        connection_core core{8};

        // Клиент подключается
        auto init_reply = core.on_new_connection(100, fd_type::CLIENT_FD);
        assert(init_reply.has_value());
        const uint64_t sid = init_reply->msg->session_id_;

        // Клиент согласует 3 потока (меньше запрошенных 8)
        auto resp_bytes = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 3);
        auto replies = core.on_data_received(100, resp_bytes);
        assert(replies.empty());
        assert(!core.client_is_ready(100));
        assert(!core.take_ready_connection(100).has_value());

        // Подключаются и регистрируются 3 воркера
        const std::vector<int> worker_fds{101, 102, 103};
        auto reg_bytes = pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid);

        for (std::size_t i = 0; i < worker_fds.size(); ++i)
        {
            int wfd = worker_fds[i];
            assert(!core.on_new_connection(wfd, fd_type::WORKER_FD).has_value());

            auto w_replies = core.on_data_received(wfd, reg_bytes);
            if (i < 2)
            {
                assert(w_replies.empty());
                assert(!core.client_is_ready(100));
            }
            else
            {
                // Последний воркер завершает рукопожатие
                assert(w_replies.size() == 1U);
                const auto& ok_reply = w_replies.front();
                assert(ok_reply.target_fd == 100);
                assert(!ok_reply.close_fd);
                assert(ok_reply.msg.has_value());
                assert(ok_reply.msg->net_message_t_ == net_codec::net_message_t::OK);
                assert(ok_reply.msg->session_id_ == sid);
                assert(core.client_is_ready(100));
            }
        }

        // Оркестратор забирает готовую сессию
        auto session = core.take_ready_connection(100);
        assert(session.has_value());
        assert(session->session_id == sid);
        assert(session->control_fd == 100);
        assert(session->real_threads_count == 3U);
        assert(session->connection_pool == worker_fds);

        // После выдачи запись в connection_core полностью очищена
        assert(!core.client_is_ready(100));
        assert(!core.take_ready_connection(100).has_value());
    }

    // Потоковость TCP: фрагментация и склейка кадров
    void test_fragmented_and_coalesced_frames()
    {
        connection_core core{2};
        auto init_reply = core.on_new_connection(10, fd_type::CLIENT_FD);
        const uint64_t sid = init_reply->msg->session_id_;

        auto resp_bytes = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 1);

        // Передаём по 1 байту
        for (std::size_t i = 0; i < resp_bytes.size(); ++i)
        {
            auto replies = core.on_data_received(10, std::span<const uint8_t>{&resp_bytes[i], 1});
            assert(replies.empty());
        }

        assert(!core.on_new_connection(11, fd_type::WORKER_FD).has_value());
        auto reg_bytes = pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid);
        auto final_replies = core.on_data_received(11, reg_bytes);

        assert(final_replies.size() == 1U);
        assert(final_replies.front().msg->net_message_t_ == net_codec::net_message_t::OK);
        assert(core.client_is_ready(10));

        // Склейка двух кадров в одном буфере для второго клиента
        auto init2 = core.on_new_connection(12, fd_type::CLIENT_FD);
        const uint64_t sid2 = init2->msg->session_id_;

        auto frame1 = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid2, 2);
        auto frame2 = pack_msg(net_codec::net_message_t::STOP_WORK, sid2);

        std::vector<uint8_t> combined;
        combined.insert(combined.end(), frame1.begin(), frame1.end());
        combined.insert(combined.end(), frame2.begin(), frame2.end());

        auto replies = core.on_data_received(12, combined);
        assert(replies.size() == 1U);
        assert(replies.front().target_fd == 12);
        assert(replies.front().close_fd);
        assert(replies.front().msg.has_value());
        assert(replies.front().msg->net_message_t_ == net_codec::net_message_t::OK);
        assert(!core.client_is_ready(12));
    }

    // Нарушения протокола и ошибочные сценарии
    void test_protocol_violations()
    {
        connection_core core{4};

        // Невалидные аргументы on_data_received
        std::vector<uint8_t> dummy{0x01};
        assert(core.on_data_received(-1, dummy).empty());
        assert(core.on_data_received(999, dummy).empty());

        auto init = core.on_new_connection(10, fd_type::CLIENT_FD);
        const uint64_t sid = init->msg->session_id_;
        assert(core.on_data_received(10, {}).empty());

        // Битый кадр от клиента -> STOP_WORK + close_fd
        std::vector<uint8_t> garbage{0xFF, 0x00, 0x01};
        auto bad_client = core.on_data_received(10, garbage);
        assert(bad_client.size() == 1U);
        assert(bad_client.front().target_fd == 10);
        assert(bad_client.front().close_fd);
        assert(bad_client.front().msg.has_value());
        assert(bad_client.front().msg->net_message_t_ == net_codec::net_message_t::STOP_WORK);
        assert(bad_client.front().msg->session_id_ == sid);

        // Битый кадр от воркера -> std::nullopt + close_fd
        core.on_new_connection(20, fd_type::WORKER_FD);
        auto bad_worker = core.on_data_received(20, garbage);
        assert(bad_worker.size() == 1U);
        assert(bad_worker.front().target_fd == 20);
        assert(bad_worker.front().close_fd);
        assert(!bad_worker.front().msg.has_value());

        // 0 потоков в ALLOC_THREADS_RESP
        auto init2 = core.on_new_connection(11, fd_type::CLIENT_FD);
        auto zero_threads = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, init2->msg->session_id_, 0);
        auto r_zero = core.on_data_received(11, zero_threads);
        assert(r_zero.size() == 1U);
        assert(r_zero.front().msg->net_message_t_ == net_codec::net_message_t::STOP_WORK);
        assert(r_zero.front().close_fd);

        // Неверный session_id в ALLOC_THREADS_RESP
        auto init3 = core.on_new_connection(12, fd_type::CLIENT_FD);
        auto wrong_sid = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, init3->msg->session_id_ + 99, 2);
        auto r_sid = core.on_data_received(12, wrong_sid);
        assert(r_sid.size() == 1U);
        assert(r_sid.front().msg->net_message_t_ == net_codec::net_message_t::STOP_WORK);
        assert(r_sid.front().close_fd);

        // Повторный ALLOC_THREADS_RESP
        auto init4 = core.on_new_connection(13, fd_type::CLIENT_FD);
        const uint64_t sid4 = init4->msg->session_id_;
        auto valid_resp = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid4, 1);
        assert(core.on_data_received(13, valid_resp).empty());
        auto r_dup = core.on_data_received(13, valid_resp);
        assert(r_dup.size() == 1U);
        assert(r_dup.front().msg->net_message_t_ == net_codec::net_message_t::STOP_WORK);
        assert(r_dup.front().close_fd);
    }

    void test_worker_registration_errors()
    {
        connection_core core{2};
        auto init = core.on_new_connection(10, fd_type::CLIENT_FD);
        const uint64_t sid = init->msg->session_id_;

        // Регистрация воркера до создания сессии
        core.on_new_connection(20, fd_type::WORKER_FD);
        auto reg_msg = pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid);
        auto early_reg = core.on_data_received(20, reg_msg);
        assert(early_reg.size() == 1U);
        assert(early_reg.front().target_fd == 20);
        assert(early_reg.front().close_fd);
        assert(!early_reg.front().msg.has_value());

        // Создаём сессию на 1 поток и заполняем её
        core.on_data_received(10, pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 1));
        core.on_new_connection(21, fd_type::WORKER_FD);
        auto ok_reg = core.on_data_received(21, reg_msg);
        assert(ok_reg.size() == 1U);
        assert(ok_reg.front().msg->net_message_t_ == net_codec::net_message_t::OK);

        // Переполнение пула (лишний воркер)
        core.on_new_connection(22, fd_type::WORKER_FD);
        auto overflow_reg = core.on_data_received(22, reg_msg);
        assert(overflow_reg.size() == 1U);
        assert(overflow_reg.front().target_fd == 22);
        assert(overflow_reg.front().close_fd);
        assert(!overflow_reg.front().msg.has_value());

        // Неожиданный тип сообщения (воркер шлёт STOP_WORK)
        core.on_new_connection(23, fd_type::WORKER_FD);
        auto bad_worker = core.on_data_received(23, pack_msg(net_codec::net_message_t::STOP_WORK, sid));
        assert(bad_worker.size() == 1U);
        assert(bad_worker.front().close_fd);
        assert(!bad_worker.front().msg.has_value());
    }

    // Штатное завершение и обрывы связи (STOP_WORK и on_disconnect)
    void test_stop_work_and_disconnect()
    {
        connection_core core{2};

        // Неизвестный / отрицательный fd при disconnect
        assert(!core.on_disconnect(-1).has_value());
        assert(!core.on_disconnect(999).has_value());

        // Отключение клиента ДО ALLOC_THREADS_RESP очищает его fd для повторного использования
        assert(core.on_new_connection(10, fd_type::CLIENT_FD).has_value());
        assert(!core.on_disconnect(10).has_value());
        assert(core.on_new_connection(10, fd_type::CLIENT_FD).has_value());

        // Отключение неавторизованного воркера очищает его fd
        core.on_new_connection(20, fd_type::WORKER_FD);
        assert(!core.on_disconnect(20).has_value());

        // Создаём активную сессию на 1 поток и регистрируем в ней повторно использованный fd 20
        auto init = core.on_new_connection(11, fd_type::CLIENT_FD);
        const uint64_t sid = init->msg->session_id_;
        core.on_data_received(11, pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 1));
        core.on_new_connection(20, fd_type::WORKER_FD);
        auto reg_ok = core.on_data_received(20, pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid));
        assert(reg_ok.size() == 1U);
        assert(core.client_is_ready(11));

        // Разрыв активной сессии клиента возвращает OK и close_fd = true
        auto disc_reply = core.on_disconnect(11);
        assert(disc_reply.has_value());
        assert(disc_reply->target_fd == 11);
        assert(disc_reply->close_fd);
        assert(disc_reply->msg.has_value());
        assert(disc_reply->msg->net_message_t_ == net_codec::net_message_t::OK);
        assert(disc_reply->msg->session_id_ == sid);
        assert(!core.client_is_ready(11));
    }
} // namespace

int main()
{
    test_new_client_connection();
    test_new_worker_and_invalid_connections();
    test_full_handshake_and_take_ready_connection();
    test_fragmented_and_coalesced_frames();
    test_protocol_violations();
    test_worker_registration_errors();
    test_stop_work_and_disconnect();

    std::cout << "All connection_core tests passed successfully!\n";
    return 0;
}
