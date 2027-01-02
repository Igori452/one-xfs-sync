#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * @brief Геометрия и параметры прямого ввода-вывода раздела XFS.
 */
typedef struct 
{
    uint32_t block_size;       ///< Размер блока данных XFS (bsize).
    uint32_t inode_size;       ///< Размер одного инода (isize).
    uint32_t ag_count;         ///< Количество Allocation Groups в разделе (agcount).
    uint32_t ag_blocks;        ///< Количество блоков в одной AG (agsize).
    uint8_t  ag_blk_log;       ///< log2(ag_blocks) из геометрии XFS.
    uint8_t  ino_pblk_log;     ///< log2(инодов в одном блоке) для точного сдвига инода.
    uint32_t dio_mem_align;    ///< Выравнивание адреса буфера в RAM для O_DIRECT (d_mem).
    uint32_t dio_offset_align; ///< Выравнивание смещения и размера чтения для O_DIRECT (d_miniosz).
    uint32_t dio_max_io_size;  ///< Максимальный размер одного O_DIRECT запроса (d_maxiosz).
} xfs_fs_info_t;

/**
 * @brief Метаданные файла или каталога, полученные с XFS.
 */
typedef struct 
{
    uint64_t inode;         ///< Номер инода в XFS.
    uint32_t ag_number;     ///< Вычисленный номер Allocation Group (0 ... ag_count - 1).
    uint64_t size;          ///< Размер файла в байтах.
    uint32_t mode;          ///< Права доступа и тип файла (stx_mode).
    int64_t  mtime_sec;     ///< Время модификации (секунды).
    int32_t  mtime_nsec;    ///< Время модификации (наносекунды).
    bool     is_dir;        ///< true, если это подкаталог.
    bool     is_regular;    ///< true, если это обычный файл с данными.
} xfs_file_meta_t;

/**
 * @brief Коллбэк потоковой обработки записей каталога, вызываемый из xfs_scan_directory().
 *
 * @param name      Нуль-терминированное имя файла или подкаталога (без родительского пути).
 * @param meta      Указатель на метаданные найденного элемента (действителен только на время вызова коллбэка).
 * @param user_data Произвольный указатель на контекст C++ (например, батчер или стек обхода директорий),
 *                  переданный в xfs_scan_directory().
 * @return true для продолжения чтения каталога; false для немедленного досрочного прерывания обхода.
 */
typedef bool (*xfs_dir_entry_cb)(const char* name, const xfs_file_meta_t* meta, void* user_data);

/**
 * @brief Проверяет, что дескриптор принадлежит разделу XFS, и считывает его геометрию и параметры O_DIRECT.
 *
 * @param dir_fd   Открытый файловый дескриптор каталога или файла внутри проверяемого раздела XFS.
 * @param out_info Указатель на структуру xfs_fs_info_t, которая будет заполнена при успехе.
 * @return 0 при успешном чтении геометрии;
 *         отрицательный код ошибки (-errno) при сбое (например, -EINVAL при невалидных аргументах
 *         или -ENOTTY, если указанный путь расположен не на файловой системе XFS).
 */
int xfs_probe_fs(int dir_fd, xfs_fs_info_t* out_info);

/**
 * @brief Вычисляет номер Allocation Group (AG) по номеру инода за O(1) с помощью битового сдвига.
 *
 * @param inode Номер инода файла или директории (stx_ino).
 * @param info  Указатель на заполненный паспорт раздела xfs_fs_info_t.
 * @return Номер Allocation Group в диапазоне [0, info->ag_count - 1] (или 0, если info == NULL).
 */
uint32_t xfs_inode_to_ag(uint64_t inode, const xfs_fs_info_t* info);

/**
 * @brief Замораживает весь раздел XFS (FIFREEZE) на уровне ядра Linux.
 *
 * Сбрасывает грязные буферы и журнал транзакций на диск и блокирует любые операции записи
 * на этот раздел XFS до вызова xfs_thaw_fs(). Требует привилегий CAP_SYS_ADMIN.
 *
 * @param mount_fd Открытый файловый дескриптор каталога внутри замораживаемого раздела XFS.
 * @return 0 при успешной заморозке;
 *         отрицательный код ошибки (-errno), например -EBUSY, если раздел уже заморожен, или -EPERM.
 */
int xfs_freeze_fs(int mount_fd);

/**
 * @brief Размораживает ранее замороженный раздел XFS (FITHAW).
 *
 * @param mount_fd Открытый файловый дескриптор каталога внутри замороженного раздела XFS.
 * @return 0 при успешной разморозке;
 *         отрицательный код ошибки (-errno) при сбое системного вызова ioctl.
 */
int xfs_thaw_fs(int mount_fd);

/**
 * @brief Открывает корневой каталог для сканирования с флагами O_RDONLY | O_DIRECTORY | O_CLOEXEC.
 * @return Файловый дескриптор (>= 0) или отрицательный код ошибки (-errno).
 */
int xfs_open_dir(const char* path);

/**
 * @brief Открывает дочерний подкаталог внутри dir_fd без перехода по симлинкам.
 * @return Файловый дескриптор (>= 0) или отрицательный код ошибки (-errno).
 */
int xfs_open_dir_at(int dir_fd, const char* name);

/**
 * @brief Создаёт дубликат файлового дескриптора с атомарным флагом FD_CLOEXEC.
 * @return Новый дескриптор (>= 0) или отрицательный код ошибки (-errno).
 */
int xfs_dup_fd(int fd);

/**
 * @brief Потоково читает содержимое одного каталога без синхронизации метаданных с диском.
 *
 * Автоматически пропускает служебные записи "." и ".." и не переходит по символическим ссылкам.
 * Сам дескриптор dir_fd не закрывается и не изменяет свою позицию при повторных вызовах.
 *
 * @param dir_fd    Открытый файловый дескриптор сканируемого каталога.
 * @param fs_info   Указатель на паспорт раздела XFS (используется для вычисления ag_number).
 * @param cb        Функция-обработчик, вызываемая для каждой найденной записи в каталоге.
 * @param user_data Пользовательский контекст, пробрасываемый в каждый вызов cb.
 * @return 0 — каталог прочитан до конца;
 *         1 — обход досрочно остановлен по возврату false из коллбэка cb;
 *         < 0 — отрицательный код системной ошибки (-errno).
 */
int xfs_scan_directory(int dir_fd, const xfs_fs_info_t* fs_info, xfs_dir_entry_cb cb, void* user_data);

/**
 * @brief Выделяет блок динамической памяти в RAM, выровненный для прямого ввода-вывода (O_DIRECT).
 *
 * @param alignment Требуемое выравнивание в байтах (обычно info.dio_mem_align; должно быть степенью двойки).
 * @param size      Размер выделяемого буфера в байтах (для O_DIRECT должен быть кратен info.dio_offset_align).
 * @return Указатель на выделенный буфер (освобождается строго через xfs_free_aligned_buffer) или NULL при ошибке.
 */
void* xfs_alloc_aligned_buffer(size_t alignment, size_t size);

/**
 * @brief Освобождает выровненный буфер памяти, выделенный функцией xfs_alloc_aligned_buffer().
 *
 * @param ptr Указатель на освобождаемую память (допускается передача NULL).
 */
void xfs_free_aligned_buffer(void* ptr);

/**
 * @brief Открывает файл внутри каталога dir_fd только для чтения без перехода по симлинкам.
 *
 * @param dir_fd        Открытый файловый дескриптор родительского каталога.
 * @param name          Имя открываемого файла относительно dir_fd.
 * @param use_direct_io true — открыть с флагом O_DIRECT (в обход page cache ядра, для крупных файлов);
 *                      false — открыть в обычном буферизованном режиме (для мелких файлов).
 * @return Файловый дескриптор открытого файла (>= 0) или отрицательный код ошибки (-errno).
 */
int xfs_open_file_at(int dir_fd, const char* name, bool use_direct_io);

#ifdef __cplusplus
}
#endif