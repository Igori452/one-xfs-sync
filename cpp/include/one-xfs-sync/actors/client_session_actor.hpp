#include "one-xfs-sync/actors/orchestrator_actor.hpp"
#include "one-xfs-sync/epoll_manager/epoll_manager.h"
#include "one-xfs-sync/utils/net_dispatcher.hpp"

class client_session_actor : public net_actor
{
    private:
        struct client_context 
        {
            unique_fd client_fd;
            net_framer framer;
            bool close_after_write {false};
        
            client_context() = delete;
            client_context(unique_fd fd);
        };

        net_dispatcher dispatcher {net_loop_get()};
        
        std::map<int, uint64_t> fd_to_sessions_;
        std::map<uint64_t, client_context> clients_;

        void handle_add_new_client(uint64_t session, unique_fd fd);
        void handle_remove_client(uint64_t session);

    protected:
        void on_receive(message& msg) override;

        void on_cleanup() noexcept override;
        void on_init() override;    

        void handle_net_event(net_event_t event) override;

    public:
        client_session_actor() = delete;
        client_session_actor(actor_ref_t orchestrator);
        void add_new_client(uint64_t session, unique_fd fd);
        void remove_client(uint64_t session);

        ~client_session_actor();
};