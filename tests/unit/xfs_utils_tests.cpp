#include "one-xfs-sync/xfs_utils/xfs_utils.h"

#include <cassert>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
#include <sys/statfs.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace
{

namespace fs = std::filesystem;
using namespace std::chrono_literals;

constexpr const char* XFS_MOUNT_PATH = "/mnt/xfs_test";
constexpr unsigned long XFS_MAGIC = 0x58465342; // XFS_SUPER_MAGIC из <linux/magic.h>

// Обязательная стартовая проверка: мы действительно работаем на примонтированном разделе XFS
void verify_xfs_environment()
{
    assert(fs::exists(XFS_MOUNT_PATH) && fs::is_directory(XFS_MOUNT_PATH));

    struct statfs sfs{};
    assert(::statfs(XFS_MOUNT_PATH, &sfs) == 0);
    if (static_cast<unsigned long>(sfs.f_type) != XFS_MAGIC)
    {
        std::cerr << "FATAL: " << XFS_MOUNT_PATH << " is NOT mounted as XFS (f_type=0x"
                  << std::hex << sfs.f_type << std::dec << "). Run container with --privileged!\n";
        std::abort();
    }
    std::cout << "[INFO] Verified real XFS filesystem at " << XFS_MOUNT_PATH << "\n";
}

// Проверка xfs_probe_fs на реальном XFS и отказ (-ENOTTY) на обычной ФС (/tmp)
void test_probe_xfs_geometry_and_reject_non_xfs()
{
    int xfs_fd = ::open(XFS_MOUNT_PATH, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    assert(xfs_fd >= 0);

    xfs_fs_info_t info{};
    int rc = xfs_probe_fs(xfs_fd, &info);
    assert(rc == 0);
    assert(info.block_size == 4096);
    assert(info.inode_size == 512);
    assert(info.ag_count == 4);
    assert(info.ag_blocks > 0);
    assert(info.ag_blk_log == 15);   // log2(32768) = 15
    assert(info.ino_pblk_log == 3);  // log2(4096 / 512) = 3
    assert(info.dio_mem_align >= 512);
    assert(info.dio_offset_align >= 512);
    assert(info.dio_max_io_size > 0);
    ::close(xfs_fd);

    // На не-XFS разделе (/tmp) xfs_probe_fs обязан вернуть -ENOTTY
    int tmp_fd = ::open("/tmp", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    assert(tmp_fd >= 0);
    xfs_fs_info_t bad_info{};
    assert(xfs_probe_fs(tmp_fd, &bad_info) == -ENOTTY);
    ::close(tmp_fd);

    std::cout << "[PASS] test_probe_xfs_geometry_and_reject_non_xfs\n";
}

// Потоковое сканирование директории, метаданные и распределение по Allocation Groups (AG)
void test_scan_directory_and_ag_distribution()
{
    const fs::path sandbox = fs::path(XFS_MOUNT_PATH) / "test_scan_ag";
    fs::remove_all(sandbox);
    fs::create_directories(sandbox);

    // Создаём 8 подкаталогов и файлы в них: XFS должен разложить их по разным Allocation Groups (0..3)
    for (int i = 0; i < 8; ++i)
    {
        fs::path sub = sandbox / ("dir_" + std::to_string(i));
        fs::create_directories(sub);
        std::ofstream ofs(sub / "payload.bin", std::ios::binary);
        std::string content(1024 + i * 100, static_cast<char>('A' + i));
        ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
    }
    // И один обычный файл прямо в корне sandbox
    {
        std::ofstream ofs(sandbox / "root_file.txt");
        ofs << "hello xfs";
    }

    int root_fd = ::open(sandbox.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    assert(root_fd >= 0);

    xfs_fs_info_t info{};
    assert(xfs_probe_fs(root_fd, &info) == 0);

    struct entry_record
    {
        std::string name;
        xfs_file_meta_t meta;
    };

    std::vector<entry_record> root_entries;
    auto cb = [](const char* name, const xfs_file_meta_t* meta, void* user_data) -> bool {
        auto* list = static_cast<std::vector<entry_record>*>(user_data);
        list->push_back(entry_record{name, *meta});
        return true;
    };

    int scan_rc = xfs_scan_directory(root_fd, &info, cb, &root_entries);
    assert(scan_rc == 0);
    assert(root_entries.size() == 9); // 8 подкаталогов + 1 файл

    std::set<uint32_t> observed_ags;
    bool found_root_file = false;

    for (const auto& item : root_entries)
    {
        assert(item.meta.inode > 0);
        assert(item.meta.ag_number < info.ag_count);
        observed_ags.insert(item.meta.ag_number);

        if (item.name == "root_file.txt")
        {
            found_root_file = true;
            assert(item.meta.is_regular);
            assert(!item.meta.is_dir);
            assert(item.meta.size == 9);
        }
        else
        {
            assert(item.meta.is_dir);
            assert(!item.meta.is_regular);
        }
    }

    assert(found_root_file);
    // Проверяем, что XFS реально распределил созданные директории минимум по 2+ разным AG
    assert(observed_ags.size() >= 2);

    // Проверяем досрочную остановку сканирования при возврате false из коллбэка
    int count_before_stop = 0;
    auto stop_cb = [](const char*, const xfs_file_meta_t*, void* user_data) -> bool {
        int* cnt = static_cast<int*>(user_data);
        ++(*cnt);
        return *cnt < 3; // Останавливаемся на 3-м элементе
    };
    assert(xfs_scan_directory(root_fd, &info, stop_cb, &count_before_stop) == 1);
    assert(count_before_stop == 3);

    ::close(root_fd);
    fs::remove_all(sandbox);
    std::cout << "[PASS] test_scan_directory_and_ag_distribution (observed AGs: " << observed_ags.size() << ")\n";
}

// Реальная заморозка ФС (FIFREEZE) и разморозка (FITHAW) на уровне ядра
void test_freeze_and_thaw_blocks_writes()
{
    const fs::path sandbox = fs::path(XFS_MOUNT_PATH) / "test_freeze";
    fs::remove_all(sandbox);
    fs::create_directories(sandbox);

    int mount_fd = ::open(sandbox.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    assert(mount_fd >= 0);

    // Замораживаем весь раздел XFS
    assert(xfs_freeze_fs(mount_fd) == 0);

    std::atomic<bool> writer_started{false};
    std::atomic<bool> writer_finished{false};
    const fs::path blocked_file = sandbox / "blocked_during_freeze.txt";

    // Запускаем фоновый поток, который пытается создать файл на замороженном XFS
    std::jthread writer([&]() {
        writer_started.store(true, std::memory_order_release);
        int fd = ::open(blocked_file.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
        assert(fd >= 0);
        assert(::write(fd, "ok", 2) == 2);
        ::close(fd);
        writer_finished.store(true, std::memory_order_release);
    });

    while (!writer_started.load(std::memory_order_acquire))
    {
        std::this_thread::sleep_for(2ms);
    }
    // Даём потоку 50 мс — ядро обязано удерживать его в состоянии ожидания (D-state)
    std::this_thread::sleep_for(50ms);
    assert(!writer_finished.load(std::memory_order_acquire));

    // Размораживаем XFS -> поток обязан мгновенно разблокироваться и дописать файл
    assert(xfs_thaw_fs(mount_fd) == 0);

    for (int i = 0; i < 100 && !writer_finished.load(std::memory_order_acquire); ++i)
    {
        std::this_thread::sleep_for(5ms);
    }
    assert(writer_finished.load(std::memory_order_acquire));
    assert(fs::exists(blocked_file));

    ::close(mount_fd);
    fs::remove_all(sandbox);
    std::cout << "[PASS] test_freeze_and_thaw_blocks_writes\n";
}

// Прямое чтение O_DIRECT с выровненным буфером (XFS_IOC_DIOINFO)
void test_direct_io_aligned_read()
{
    const fs::path sandbox = fs::path(XFS_MOUNT_PATH) / "test_dio";
    fs::remove_all(sandbox);
    fs::create_directories(sandbox);

    int dir_fd = ::open(sandbox.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    assert(dir_fd >= 0);

    xfs_fs_info_t info{};
    assert(xfs_probe_fs(dir_fd, &info) == 0);

    // Размер файла делаем строго кратным dio_offset_align (например, 16 КБ)
    const size_t file_size = 16384;
    std::vector<uint8_t> expected_data(file_size);
    for (size_t i = 0; i < file_size; ++i)
    {
        expected_data[i] = static_cast<uint8_t>(i & 0xFF);
    }

    {
        std::ofstream ofs(sandbox / "direct.bin", std::ios::binary);
        ofs.write(reinterpret_cast<const char*>(expected_data.data()), static_cast<std::streamsize>(file_size));
    }

    int file_fd = xfs_open_file_at(dir_fd, "direct.bin", true);
    assert(file_fd >= 0);

    void* aligned_buf = xfs_alloc_aligned_buffer(info.dio_mem_align, file_size);
    assert(aligned_buf != nullptr);

    ssize_t bytes_read = ::pread(file_fd, aligned_buf, file_size, 0);
    assert(bytes_read == static_cast<ssize_t>(file_size));
    assert(std::memcmp(aligned_buf, expected_data.data(), file_size) == 0);

    xfs_free_aligned_buffer(aligned_buf);
    ::close(file_fd);
    ::close(dir_fd);
    fs::remove_all(sandbox);
    std::cout << "[PASS] test_direct_io_aligned_read\n";
}

} // namespace

int main()
{
    verify_xfs_environment();
    test_probe_xfs_geometry_and_reject_non_xfs();
    test_scan_directory_and_ag_distribution();
    test_freeze_and_thaw_blocks_writes();
    test_direct_io_aligned_read();
    std::cout << "All XFS low-level utils tests passed!\n";
    return 0;
}
