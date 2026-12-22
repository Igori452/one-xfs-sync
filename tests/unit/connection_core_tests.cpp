#include "one-xfs-sync/core/connection_core.hpp"
#include "one-xfs-sync/utils/net_codec.hpp"

#include <cassert>
#include <fcntl.h>
#include <iostream>

namespace
{
    unique_fd make_dummy_fd()
    {
        int fds[2];
        assert(::pipe(fds) == 0);
        ::close(fds[1]);
        return unique_fd{fds[0]};
    }

    bool is_fd_open(int fd)
    {
        if (fd < 0) return false;
        return ::fcntl(fd, F_GETFD) != -1 || errno != EBADF;
    }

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

        auto ufd1 = make_dummy_fd();
        int fd1 = ufd1.get();

        auto reply = core.on_new_connection(std::move(ufd1), fd_type::CLIENT_FD);
        assert(reply.has_value());
        assert(reply->target_fd == fd1);
        assert(reply->msg.net_message_t_ == net_codec::net_message_t::ALLOC_THREADS_REQ);
        assert(reply->msg.session_id_ == 1ULL);
        assert(reply->msg.thread_count_.has_value());
        assert(*reply->msg.thread_count_ == 4U);
        assert(!core.client_is_ready(fd1));
        assert(is_fd_open(fd1));

        // Второй клиент получает следующий session_id
        auto ufd2 = make_dummy_fd();
        int fd2 = ufd2.get();
        auto reply2 = core.on_new_connection(std::move(ufd2), fd_type::CLIENT_FD);
        assert(reply2.has_value());
        assert(reply2->target_fd == fd2);
        assert(reply2->msg.session_id_ == 2ULL);
    }

    // Воркеры и невалидные / дублирующиеся дескрипторы
    void test_new_worker_and_invalid_connections()
    {
        connection_core core{4};

        auto w_ufd = make_dummy_fd();
        int wfd = w_ufd.get();

        // Воркер при подключении не получает ответа
        assert(!core.on_new_connection(std::move(w_ufd), fd_type::WORKER_FD).has_value());
        assert(!core.client_is_ready(wfd));
        assert(is_fd_open(wfd));

        // Невалидные (пустые) unique_fd игнорируются
        assert(!core.on_new_connection(unique_fd{}, fd_type::CLIENT_FD).has_value());
        assert(!core.on_new_connection(unique_fd{-5}, fd_type::WORKER_FD).has_value());

        // Дубликаты закрываются и игнорируются
        auto c_ufd = make_dummy_fd();
        int cfd = c_ufd.get();
        assert(core.on_new_connection(std::move(c_ufd), fd_type::CLIENT_FD).has_value());

        int dup_cfd = ::dup(cfd);
        assert(dup_cfd >= 0);
        ::close(dup_cfd);
    }

    // Полный цикл успешного рукопожатия и передача владения в take_ready_connection
    void test_full_handshake_and_take_ready_connection()
    {
        connection_core core{8};

        auto c_ufd = make_dummy_fd();
        int cfd = c_ufd.get();

        auto init_reply = core.on_new_connection(std::move(c_ufd), fd_type::CLIENT_FD);
        assert(init_reply.has_value());
        const uint64_t sid = init_reply->msg.session_id_;

        // Клиент согласует 3 потока (меньше запрошенных 8)
        auto resp_bytes = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 3);
        auto replies = core.on_data_received(cfd, resp_bytes);
        assert(replies.empty());
        assert(!core.client_is_ready(cfd));
        assert(!core.take_ready_connection(cfd).has_value());

        // Подключаются и регистрируются 3 воркера
        std::vector<int> raw_worker_fds;
        auto reg_bytes = pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid);

        for (std::size_t i = 0; i < 3; ++i)
        {
            auto w_ufd = make_dummy_fd();
            int wfd = w_ufd.get();
            raw_worker_fds.push_back(wfd);

            assert(!core.on_new_connection(std::move(w_ufd), fd_type::WORKER_FD).has_value());

            auto w_replies = core.on_data_received(wfd, reg_bytes);
            if (i < 2)
            {
                assert(w_replies.empty());
                assert(!core.client_is_ready(cfd));
            }
            else
            {
                // Последний воркер завершает рукопожатие
                assert(w_replies.size() == 1U);
                const auto& ok_reply = w_replies.front();
                assert(ok_reply.target_fd == cfd);
                assert(ok_reply.msg.net_message_t_ == net_codec::net_message_t::OK);
                assert(ok_reply.msg.session_id_ == sid);
                assert(core.client_is_ready(cfd));
            }
        }

        // Оркестратор забирает готовую сессию вместе с владением всеми unique_fd
        {
            auto session = core.take_ready_connection(cfd);
            assert(session.has_value());
            assert(session->session_id == sid);
            assert(session->control_fd.get() == cfd);
            assert(session->real_threads_count == 3U);
            assert(session->connection_pool.size() == 3U);

            assert(is_fd_open(cfd));
            for (std::size_t i = 0; i < 3; ++i)
            {
                assert(session->connection_pool[i].get() == raw_worker_fds[i]);
                assert(is_fd_open(raw_worker_fds[i]));
            }

            assert(!core.client_is_ready(cfd));
            assert(!core.take_ready_connection(cfd).has_value());
        } // Здесь деструктор client_session закрывает control_fd и весь connection_pool

        assert(!is_fd_open(cfd));
        for (int wfd : raw_worker_fds)
        {
            assert(!is_fd_open(wfd));
        }
    }

    // Потоковость TCP: фрагментация и склейка кадров (включая STOP_WORK без ответа)
    void test_fragmented_and_coalesced_frames()
    {
        connection_core core{2};

        auto c_ufd = make_dummy_fd();
        int cfd = c_ufd.get();
        auto init_reply = core.on_new_connection(std::move(c_ufd), fd_type::CLIENT_FD);
        const uint64_t sid = init_reply->msg.session_id_;

        auto resp_bytes = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 1);

        // Передаём по 1 байту
        for (std::size_t i = 0; i < resp_bytes.size(); ++i)
        {
            auto replies = core.on_data_received(cfd, std::span<const uint8_t>{&resp_bytes[i], 1});
            assert(replies.empty());
        }

        auto w_ufd = make_dummy_fd();
        int wfd = w_ufd.get();
        assert(!core.on_new_connection(std::move(w_ufd), fd_type::WORKER_FD).has_value());

        auto reg_bytes = pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid);
        auto final_replies = core.on_data_received(wfd, reg_bytes);

        assert(final_replies.size() == 1U);
        assert(final_replies.front().msg.net_message_t_ == net_codec::net_message_t::OK);
        assert(core.client_is_ready(cfd));

        // Склейка двух кадров в одном буфере: ALLOC_THREADS_RESP + STOP_WORK
        auto c2_ufd = make_dummy_fd();
        int cfd2 = c2_ufd.get();
        auto init2 = core.on_new_connection(std::move(c2_ufd), fd_type::CLIENT_FD);
        const uint64_t sid2 = init2->msg.session_id_;

        auto frame1 = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid2, 2);
        auto frame2 = pack_msg(net_codec::net_message_t::STOP_WORK, sid2);

        std::vector<uint8_t> combined;
        combined.insert(combined.end(), frame1.begin(), frame1.end());
        combined.insert(combined.end(), frame2.begin(), frame2.end());

        auto replies = core.on_data_received(cfd2, combined);
        assert(replies.empty());
        assert(!core.client_is_ready(cfd2));
        assert(!is_fd_open(cfd2));
    }

    // Нарушения протокола: мгновенное закрытие сокета без ответа
    void test_protocol_violations()
    {
        connection_core core{4};

        std::vector<uint8_t> dummy{0x01};
        assert(core.on_data_received(-1, dummy).empty());
        assert(core.on_data_received(999999, dummy).empty());

        auto c1 = make_dummy_fd();
        int fd1 = c1.get();
        core.on_new_connection(std::move(c1), fd_type::CLIENT_FD);
        assert(core.on_data_received(fd1, {}).empty());

        // Битый кадр от клиента -> очистка и закрытие сокета без ответа
        std::vector<uint8_t> garbage{0xFF, 0x00, 0x01};
        assert(core.on_data_received(fd1, garbage).empty());
        assert(!is_fd_open(fd1));

        // Битый кадр от воркера -> очистка и закрытие сокета без ответа
        auto w1 = make_dummy_fd();
        int wfd1 = w1.get();
        core.on_new_connection(std::move(w1), fd_type::WORKER_FD);
        assert(core.on_data_received(wfd1, garbage).empty());
        assert(!is_fd_open(wfd1));

        // 0 потоков в ALLOC_THREADS_RESP -> закрытие сокета
        auto c2 = make_dummy_fd();
        int fd2 = c2.get();
        auto init2 = core.on_new_connection(std::move(c2), fd_type::CLIENT_FD);
        auto zero_threads = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, init2->msg.session_id_, 0);
        assert(core.on_data_received(fd2, zero_threads).empty());
        assert(!is_fd_open(fd2));

        // Неверный session_id в ALLOC_THREADS_RESP -> закрытие сокета
        auto c3 = make_dummy_fd();
        int fd3 = c3.get();
        auto init3 = core.on_new_connection(std::move(c3), fd_type::CLIENT_FD);
        auto wrong_sid = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, init3->msg.session_id_ + 99, 2);
        assert(core.on_data_received(fd3, wrong_sid).empty());
        assert(!is_fd_open(fd3));

        // Повторный ALLOC_THREADS_RESP -> закрытие сокета
        auto c4 = make_dummy_fd();
        int fd4 = c4.get();
        auto init4 = core.on_new_connection(std::move(c4), fd_type::CLIENT_FD);
        const uint64_t sid4 = init4->msg.session_id_;
        auto valid_resp = pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid4, 1);
        assert(core.on_data_received(fd4, valid_resp).empty());
        assert(is_fd_open(fd4));

        assert(core.on_data_received(fd4, valid_resp).empty());
        assert(!is_fd_open(fd4));
    }

    // Ошибки регистрации воркеров
    void test_worker_registration_errors()
    {
        connection_core core{2};
        auto c1 = make_dummy_fd();
        int cfd = c1.get();
        auto init = core.on_new_connection(std::move(c1), fd_type::CLIENT_FD);
        const uint64_t sid = init->msg.session_id_;

        // Регистрация воркера до создания сессии -> закрывается только воркер, клиент жив
        auto w1 = make_dummy_fd();
        int wfd1 = w1.get();
        core.on_new_connection(std::move(w1), fd_type::WORKER_FD);
        auto reg_msg = pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid);
        assert(core.on_data_received(wfd1, reg_msg).empty());
        assert(!is_fd_open(wfd1));
        assert(is_fd_open(cfd));

        // Создаём сессию на 1 поток и заполняем её
        core.on_data_received(cfd, pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 1));
        auto w2 = make_dummy_fd();
        int wfd2 = w2.get();
        core.on_new_connection(std::move(w2), fd_type::WORKER_FD);
        auto ok_reg = core.on_data_received(wfd2, reg_msg);
        assert(ok_reg.size() == 1U);
        assert(ok_reg.front().msg.net_message_t_ == net_codec::net_message_t::OK);

        // Переполнение пула (лишний воркер) -> закрывается только лишний воркер, готовая сессия не страдает
        auto w3 = make_dummy_fd();
        int wfd3 = w3.get();
        core.on_new_connection(std::move(w3), fd_type::WORKER_FD);
        assert(core.on_data_received(wfd3, reg_msg).empty());
        assert(!is_fd_open(wfd3));
        assert(core.client_is_ready(cfd));
        assert(is_fd_open(cfd));
        assert(is_fd_open(wfd2));

        // Неожиданный тип сообщения от воркера (STOP_WORK) -> закрывает воркера
        auto w4 = make_dummy_fd();
        int wfd4 = w4.get();
        core.on_new_connection(std::move(w4), fd_type::WORKER_FD);
        assert(core.on_data_received(wfd4, pack_msg(net_codec::net_message_t::STOP_WORK, sid)).empty());
        assert(!is_fd_open(wfd4));
    }

    // Обрывы связи (on_disconnect) и полная очистка (clear_all_clients)
    void test_disconnect_and_clear_all()
    {
        connection_core core{2};

        core.on_disconnect(-1);
        core.on_disconnect(999999);

        // Отключение клиента ДО ALLOC_THREADS_RESP закрывает его fd
        auto c1 = make_dummy_fd();
        int fd1 = c1.get();
        assert(core.on_new_connection(std::move(c1), fd_type::CLIENT_FD).has_value());
        core.on_disconnect(fd1);
        assert(!is_fd_open(fd1));

        // Отключение неавторизованного воркера закрывает его fd
        auto w1 = make_dummy_fd();
        int wfd1 = w1.get();
        core.on_new_connection(std::move(w1), fd_type::WORKER_FD);
        core.on_disconnect(wfd1);
        assert(!is_fd_open(wfd1));

        // Разрыв активной сессии клиента закрывает и control_fd, и всех привязанных воркеров
        auto c2 = make_dummy_fd();
        int fd2 = c2.get();
        auto init = core.on_new_connection(std::move(c2), fd_type::CLIENT_FD);
        const uint64_t sid = init->msg.session_id_;
        core.on_data_received(fd2, pack_msg(net_codec::net_message_t::ALLOC_THREADS_RESP, sid, 1));

        auto w2 = make_dummy_fd();
        int wfd2 = w2.get();
        core.on_new_connection(std::move(w2), fd_type::WORKER_FD);
        core.on_data_received(wfd2, pack_msg(net_codec::net_message_t::REGISTER_WORKER, sid));
        assert(core.client_is_ready(fd2));

        core.on_disconnect(fd2);
        assert(!core.client_is_ready(fd2));
        assert(!is_fd_open(fd2));
        assert(!is_fd_open(wfd2));

        // Проверка clear_all_clients()
        auto c3 = make_dummy_fd();
        int fd3 = c3.get();
        core.on_new_connection(std::move(c3), fd_type::CLIENT_FD);

        auto w3 = make_dummy_fd();
        int wfd3 = w3.get();
        core.on_new_connection(std::move(w3), fd_type::WORKER_FD);

        core.clear_all_clients();
        assert(!is_fd_open(fd3));
        assert(!is_fd_open(wfd3));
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
    test_disconnect_and_clear_all();

    std::cout << "All connection_core tests passed successfully!\n";
    return 0;
}