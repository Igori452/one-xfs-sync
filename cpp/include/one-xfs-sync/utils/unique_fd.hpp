#pragma once

/**
 * @brief Эксклюзивный RAII-владелец системного файлового дескриптора.
 *
 * Гарантирует автоматический вызов close() при выходе из области видимости или перезаписи.
 * Запрещает копирование и поддерживает семантику перемещения.
 */
class unique_fd 
{
    private:
        int fd_ {-1};
    
    public:
        unique_fd() noexcept = default;
        explicit unique_fd(int fd) noexcept;

        unique_fd(const unique_fd&) = delete;
        unique_fd& operator=(const unique_fd&) = delete;

        unique_fd(unique_fd&& other) noexcept;
        unique_fd& operator=(unique_fd&& other) noexcept;

        /**
         * @brief Проверяет, содержит ли обёртка валидный дескриптор (fd >= 0).
         */
        explicit operator bool() const noexcept;

        /**
         * @brief Возвращает сырой файловый дескриптор без передачи владения.
         */
        int get() const noexcept;

        /**
         * @brief Закрывает текущий дескриптор (если он валиден) и принимает во владение new_fd.
         * @param new_fd Новый дескриптор (по умолчанию -1 — просто закрыть текущий).
         */
        void reset(int new_fd = -1) noexcept;

        /**
         * @brief Освобождает владение дескриптором без его закрытия и сбрасывает внутреннее состояние в -1.
         * @return Сырой файловый дескриптор, за закрытие которого теперь отвечает вызывающий код.
         */
        int release() noexcept;

        ~unique_fd() noexcept;
};