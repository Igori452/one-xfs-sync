#pragma once

#include <cstdint>
#include <optional>
#include <vector>
#include <span>

/**
 * @brief Бинарный кодек для сериализации и десериализации сетевых сообщений протокола.
 *
 * Формат кадра:
 * - [1 байт]  тип сообщения (net_message_t)
 * - [8 байт]  идентификатор сессии (session_id_)
 * - [2 байта] количество потоков (thread_count_, опционально — зависит от типа сообщения)
 */
namespace net_codec 
{
    /**
     * @brief Типы сетевых сообщений протокола.
     */
    enum class net_message_t : uint8_t
    {
        ALLOC_THREADS_REQ   = 1,    ///< Запрос на выделение потоков (требует thread_count_).
        ALLOC_THREADS_RESP  = 2,    ///< Ответ о выделении потоков (требует thread_count_).
        OK                  = 3,    ///< Подтверждение успешного выполнения (только заголовок).
        STOP_WORK           = 4,    ///< Команда остановки работы сессии (только заголовок).
        REGISTER_WORKER     = 5,    ///< Регистрация рабочего сокета в пуле сессии (только заголовок).
    };

    /**
     * @brief Структура распарсенного сетевого сообщения.
     */
    struct net_message 
    {   
        net_message_t net_message_t_;            ///< Тип сообщения.
        uint64_t session_id_;                    ///< Уникальный идентификатор сессии.
        std::optional<uint16_t> thread_count_;   ///< Количество потоков (присутствует для ALLOC_THREADS_*).
    };

    /// Размер базового заголовка сообщения в байтах (тип + session_id).
    constexpr std::size_t HEADER_SIZE = sizeof(net_message_t) + sizeof(uint64_t);   // 9

    /// Максимальный размер полного кадра с полезной нагрузкой в байтах.
    constexpr std::size_t FULL_SIZE = HEADER_SIZE + sizeof(uint16_t);               // 11

    /**
     * @brief Определяет ожидаемую длину полного кадра по первому байту заголовка.
     *
     * @param msg_header Первый байт входящего пакета (код типа сообщения).
     * @return Размер кадра в байтах (HEADER_SIZE или FULL_SIZE), либо std::nullopt при неизвестном типе.
     */
    std::optional<std::size_t> expected_frame_size(const uint8_t msg_header);

    /**
     * @brief Сериализует структуру сообщения в бинарный буфер для отправки по сети.
     *
     * @param msg Исходная структура сообщения.
     * @return Вектор байт готового кадра, либо std::nullopt при невалидных полях сообщения.
     */
    std::optional<std::vector<uint8_t>> encode(const net_message& msg);

    /**
     * @brief Десериализует бинарный кадр в структуру сообщения.
     *
     * @param data Срез байт, содержащий ровно один полный кадр.
     * @return Распарсенное сообщение, либо std::nullopt при неверной длине или ошибке формата.
     */
    std::optional<net_message> decode(std::span<const uint8_t> data);
}