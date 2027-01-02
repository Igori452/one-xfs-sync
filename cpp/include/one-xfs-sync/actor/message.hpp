#pragma once

#include "one-xfs-sync/core/connection_core.hpp"

#include <variant>

class actor;
using actor_ref_t = std::shared_ptr<actor>;

enum class actor_role
{
    CONNECTION_ACTOR,
    CLIENT_SESSION_ACTOR,
    SCANNER_ACTOR,
};

/**
 * @brief Системный запрос проверки работоспособности.
 *
 * Отправляется оркестратором управляемому актору (supervised_actor), чтобы убедиться,
 * что его цикл обработки событий (event loop) не заблокирован.
 */
struct sys_ping 
{
    actor_ref_t sender; ///< Ссылка на инициатора проверки (обычно оркестратор).
    std::size_t seq;
};

/**
 * @brief Системная команда принудительной перезагрузки актора.
 *
 * Отправляется оркестратором при переводе актора в состояние FAILED (или при плановом сбросе).
 * Инициирует вызов on_reset() (очистка ресурсов и повторная инициализация) внутри актора.
 */
struct sys_restart
{
    actor_ref_t sender; ///< Ссылка на инициатора перезапуска (оркестратор).
};

/**
 * @brief Системный ответ на запрос sys_ping.
 *
 * Подтверждает, что поток и почтовый ящик актора живы и обрабатывают входящие команды.
 */
struct sys_pong
{
    actor_ref_t sender; ///< Ссылка на откликнувшийся актор.
    std::size_t seq;
    bool is_starting;   ///< Флаг штатного рабочего состояния актора (true — RUNNING, false — FAILED).
};

/**
 * @brief Системное уведомление о готовности актора к работе.
 *
 * Отправляется актором оркестратору после успешного запуска или завершения процедуры
 * перезагрузки (sys_restart) и перехода в состояние RUNNING.
 */
struct sys_actor_ready 
{
    actor_ref_t sender; ///< Ссылка на актор, подтвердивший готовность.
};

/**
 * @brief Системное уведомление о критическом сбое внутри актора.
 *
 * Формируется защитным барьером safe_execute (или при неудачном рестарте) после
 * аварийной очистки ресурсов (on_cleanup) и перевода актора в состояние FAILED.
 */
struct sys_actor_failed
{
    actor_ref_t sender; ///< Ссылка на актор, в котором произошёл сбой.
    std::string reason; ///< Диагностическое описание причины сбоя (текст исключения).
};

struct sys_worker_failed 
{
    std::string reason;
};

struct sys_add_peer 
{
    actor_ref_t new_peer;
    actor_role role;
};

/**
 * @brief Доменное событие сетевого коннектора о полной сборке клиентской сессии.
 *
 * Передаётся от connection_actor оркестратору после успешного завершения трёхстороннего
 * рукопожатия и подключения всех заявленных рабочих потоков. Переносит монопольное
 * RAII-владение всеми файловыми дескрипторами сессии (control_fd и connection_pool).
 */
struct msg_connection_actor_session_ready
{
    client_session session; ///< Сформированный контекст сессии с переданным владением unique_fd.
};

struct msg_new_client
{
    uint64_t session;
    unique_fd client_fd;
};

struct msg_path_req 
{
    std::string path;
    uint64_t session;
};

struct msg_client_disconnected 
{
    actor_ref_t sender;
    uint64_t session;
};

struct msg_path_resp
{
    uint64_t session;
    std::string path;
    bool successfull;
};

struct msg_scan_session_done 
{
    uint64_t session;
};

/**
 * @brief Универсальный контейнер межпоточного обмена сообщениями между акторами.
 */
using message = std::variant<
    sys_ping,
    sys_restart,
    sys_pong,
    sys_actor_ready,
    sys_actor_failed,
    sys_worker_failed,
    msg_connection_actor_session_ready,
    sys_add_peer,
    msg_new_client,
    msg_path_req,
    msg_client_disconnected,
    msg_path_resp,
    msg_scan_session_done
>;

template <typename... Ts>
struct overloaded : Ts...
{
    using Ts::operator()...;
};
