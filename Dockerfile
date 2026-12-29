FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    gdb \
    liburing-dev \
    libacl1-dev \
    xfsprogs \
    xfslibs-dev \
    util-linux \
    lvm2 \
    fio \
    curl \
    ca-certificates \
    git \
    procps \
    && rm -rf /var/lib/apt/lists/*

# Создаём и форматируем образ XFS на этапе сборки образа
RUN mkdir -p /mnt/xfs_test && \
    truncate -s 512M /var/tmp/xfs_test.img && \
    mkfs.xfs -f -d agcount=4 /var/tmp/xfs_test.img

WORKDIR /app
ENTRYPOINT ["/bin/sh", "-c", "mountpoint -q /mnt/xfs_test || mount -o loop /var/tmp/xfs_test.img /mnt/xfs_test; exec \"$@\"", "--"]
CMD ["sleep", "infinity"]
