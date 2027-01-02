#include "one-xfs-sync/xfs_utils/xfs_utils.h"

#include <errno.h>
#include <string.h>
#include <xfs/xfs.h>
#include <xfs/xfs_fs.h>
#include <dirent.h>
#include <stdlib.h>

static uint8_t calc_log2_u32(uint32_t val) 
{
    uint8_t log = 0;
    while ((1U << log) < val && log < 31) 
    {
        ++log;
    }
    return log;
}

int xfs_probe_fs(int dir_fd, xfs_fs_info_t* out_info) 
{
    if (dir_fd < 0 || !out_info) return -EINVAL;

    memset(out_info, 0, sizeof(*out_info));

    struct xfs_fsop_geom geom;
    memset(&geom, 0, sizeof(geom));

    if (ioctl(dir_fd, XFS_IOC_FSGEOMETRY, &geom) < 0)
    {
        return -errno;
    }

    out_info->block_size    = geom.blocksize;
    out_info->inode_size    = geom.inodesize;
    out_info->ag_count      = geom.agcount;
    out_info->ag_blocks     = geom.agblocks;
    out_info->ag_blk_log    = calc_log2_u32(geom.agblocks);

    uint32_t inodes_per_block   = (geom.inodesize > 0) ? (geom.blocksize / geom.inodesize) : 1;
    out_info->ino_pblk_log      = calc_log2_u32(inodes_per_block);

    long page_sz        = sysconf(_SC_PAGESIZE);
    uint32_t min_page   = (page_sz > 0) ? (uint32_t)page_sz : 4096;
    uint32_t align      = (geom.blocksize > min_page) ? geom.blocksize : min_page;

    out_info->dio_mem_align    = align;
    out_info->dio_offset_align = (geom.sectsize > 0) ? geom.sectsize : 512;
    out_info->dio_max_io_size  = align * 256;

    return 0;
}

uint32_t xfs_inode_to_ag(uint64_t inode, const xfs_fs_info_t* info)
{
    if (!info || info->ag_count <= 1) return 0;
    
    uint8_t total_shift = info->ag_blk_log + info->ino_pblk_log;
    uint32_t ag = (uint32_t)(inode >> total_shift);
    return ag < info->ag_count ? ag : (ag % info->ag_count);
}

int xfs_freeze_fs(int mount_fd)
{
    if (mount_fd < 0) return -EINVAL;
    if (ioctl(mount_fd, FIFREEZE, 0) < 0)
    {
        return -errno;
    }
    return 0;
}

int xfs_thaw_fs(int mount_fd)
{
    if (mount_fd < 0) return -EINVAL;
    if (ioctl(mount_fd, FITHAW, 0) < 0)
    {
        return -errno;
    }
    return 0;
}

int xfs_open_dir(const char* path)
{
    if (!path) return -EINVAL;
    int fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    return (fd < 0) ? -errno : fd;
}

int xfs_open_dir_at(int dir_fd, const char* name)
{
    if (dir_fd < 0 || !name) return -EINVAL;
    int fd = openat(dir_fd, name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    return (fd < 0) ? -errno : fd;
}

int xfs_dup_fd(int fd)
{
    if (fd < 0) return -EINVAL;
    int dup_fd = fcntl(fd, F_DUPFD_CLOEXEC, 0);
    return (dup_fd < 0) ? -errno : dup_fd;
}

int xfs_scan_directory(int dir_fd, const xfs_fs_info_t* fs_info, xfs_dir_entry_cb cb, void* user_data)
{
    if (dir_fd < 0 || !fs_info || !cb) return -EINVAL;

    int dup_fd = fcntl(dir_fd, F_DUPFD_CLOEXEC, 0);
    if (dup_fd < 0) return -errno;

    DIR* dir = fdopendir(dup_fd);
    if (!dir)
    {
        int err = -errno;
        close(dup_fd);
        return err;
    }

    rewinddir(dir);

    struct dirent* entry = NULL;
    int result = 0;

    while (true)
    {
        errno = 0;
        entry = readdir(dir);
        if (!entry)
        {
            if (errno != 0) result = -errno;
            break;
        }

        if (entry->d_name[0] == '.' &&
           (entry->d_name[1] == '\0' || (entry->d_name[1] == '.' && entry->d_name[2] == '\0'))) 
        {
            continue;
        }

        struct statx stx;
        const unsigned int mask = STATX_TYPE | STATX_MODE | STATX_INO | STATX_SIZE | STATX_MTIME;
        if (statx(dir_fd, entry->d_name, AT_SYMLINK_NOFOLLOW | AT_STATX_DONT_SYNC, mask, &stx) != 0)
        {
            result = -errno;
            break;
        }

        xfs_file_meta_t meta;
        meta.inode      = stx.stx_ino;
        meta.ag_number  = xfs_inode_to_ag(stx.stx_ino, fs_info);
        meta.size       = stx.stx_size;
        meta.mode       = stx.stx_mode;
        meta.mtime_sec  = stx.stx_mtime.tv_sec;
        meta.mtime_nsec = (int32_t)stx.stx_mtime.tv_nsec;
        meta.is_dir     = S_ISDIR(stx.stx_mode);
        meta.is_regular = S_ISREG(stx.stx_mode);

        if (!cb(entry->d_name, &meta, user_data))
        {
            result = 1;
            break;
        }
    }

    closedir(dir);
    return result;
}

void* xfs_alloc_aligned_buffer(size_t alignment, size_t size)
{
    if (alignment < sizeof(void*)) alignment = sizeof(void*);
    void* ptr = NULL;

    if (posix_memalign(&ptr, alignment, size) != 0)
    {
        return NULL;
    }

    return ptr;
}

void xfs_free_aligned_buffer(void* ptr)
{
    free(ptr);
}

int xfs_open_file_at(int dir_fd, const char* name, bool use_direct_io)
{
    if (dir_fd < 0 || !name) return -EINVAL;

    int flags = O_RDONLY | O_NOFOLLOW | O_CLOEXEC;
    if (use_direct_io) 
    {
        flags |= O_DIRECT;
    }

    int fd = openat(dir_fd, name, flags);
    if (fd < 0) return -errno;
    return fd;
}