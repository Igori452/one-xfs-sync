#include "one-xfs-sync/utils/unique_fd.hpp"

#include <cassert>
#include <fcntl.h>
#include <iostream>
#include <unistd.h>

namespace
{
    int make_pipe_fd()
    {
        int fds[2];
        assert(::pipe(fds) == 0);
        ::close(fds[1]); // Пишущий конец не нужен
        return fds[0];
    }

    bool is_fd_open(int fd)
    {
        if (fd < 0) return false;
        return ::fcntl(fd, F_GETFD) != -1 || errno != EBADF;
    }

    // Дефолтный конструктор и автоматическое закрытие при разрушении (RAII)
    void test_default_and_raii_close()
    {
        unique_fd empty;
        assert(!static_cast<bool>(empty));
        assert(empty.get() == -1);
        assert(empty.release() == -1);

        int raw = make_pipe_fd();
        assert(is_fd_open(raw));
        {
            unique_fd guard(raw);
            assert(static_cast<bool>(guard));
            assert(guard.get() == raw);
        } // Деструктор должен вызвать close(raw)

        assert(!is_fd_open(raw));
    }

    // Move-конструктор, move-присваивание и self-move
    void test_move_semantics()
    {
        int fd1 = make_pipe_fd();
        int fd2 = make_pipe_fd();

        {
            unique_fd a(fd1);
            unique_fd b(std::move(a));
            assert(!static_cast<bool>(a));
            assert(a.get() == -1);
            assert(b.get() == fd1);
            assert(is_fd_open(fd1));

            unique_fd c(fd2);
            c = std::move(b); // fd2 должен закрыться, fd1 перейти в c
            assert(!is_fd_open(fd2));
            assert(is_fd_open(fd1));
            assert(c.get() == fd1);
            assert(b.get() == -1);

            // Проверка безопасного самоприсваивания
            auto& ref = c;
            c = std::move(ref);
            assert(is_fd_open(fd1));
            assert(c.get() == fd1);
        }

        assert(!is_fd_open(fd1));
    }

    // Методы reset() и release()
    void test_reset_and_release()
    {
        int fd1 = make_pipe_fd();
        int fd2 = make_pipe_fd();

        unique_fd ufd(fd1);
        ufd.reset(fd2); // Закрывает fd1 и принимает fd2
        assert(!is_fd_open(fd1));
        assert(is_fd_open(fd2));
        assert(ufd.get() == fd2);

        int released = ufd.release(); // Отдает fd2 наружу без закрытия
        assert(released == fd2);
        assert(ufd.get() == -1);
        assert(!static_cast<bool>(ufd));
        assert(is_fd_open(fd2));

        ::close(released);
    }
} // namespace

int main()
{
    test_default_and_raii_close();
    test_move_semantics();
    test_reset_and_release();

    std::cout << "All unique_fd tests passed successfully!\n";
    return 0;
}
